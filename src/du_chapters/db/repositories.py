"""All SQL, grouped by the concern it serves.

Keeping statements out of the orchestration layer means ``pipeline.py`` reads as
a sequence of steps, and the SQL can be reviewed on its own.
"""

from __future__ import annotations

import logging
from collections.abc import Sequence
from datetime import datetime
from typing import Any
from uuid import UUID

from psycopg import Connection
from psycopg.rows import DictRow
from psycopg.types.json import Json

from du_chapters.models import (
    ChapterRecord,
    PipelineState,
    RejectedRecord,
    RunPlan,
    RunResult,
    RunWindow,
)

logger = logging.getLogger(__name__)

STAGING = "du_raw.university_chapters_staging"
DESTINATION = "du.university_chapters"


class StateRepository:
    """Reads and advances the resume anchor for one pipeline."""

    def __init__(self, conn: Connection[DictRow], pipeline_name: str) -> None:
        self._conn = conn
        self._pipeline = pipeline_name

    def get_or_create(self) -> PipelineState:
        """Return the pipeline's anchor, seeding a fresh row on first run."""
        row = self._conn.execute(
            """
            INSERT INTO etl_meta.pipeline_state (pipeline_name) VALUES (%s)
            ON CONFLICT (pipeline_name) DO UPDATE SET pipeline_name = EXCLUDED.pipeline_name
            RETURNING pipeline_name, last_success_at, last_object_id,
                      last_full_reconcile_at, last_run_id
            """,
            (self._pipeline,),
        ).fetchone()
        assert row is not None
        return PipelineState(
            pipeline_name=row["pipeline_name"],
            last_success_at=row["last_success_at"],
            last_object_id=row["last_object_id"] or 0,
            last_full_reconcile_at=row["last_full_reconcile_at"],
            last_run_id=row["last_run_id"],
        )

    def advance(self, state: PipelineState) -> None:
        """Move the anchor forward to the values carried by ``state``.

        ``GREATEST`` makes this monotonic, so a backfill replaying an old window
        can never drag the anchor backwards. Passing ``None`` leaves a component
        untouched, since Postgres' ``GREATEST`` ignores NULL arguments.
        """
        self._conn.execute(
            """
            INSERT INTO etl_meta.pipeline_state AS s (
                pipeline_name, last_success_at, last_object_id,
                last_full_reconcile_at, last_run_id, updated_at
            )
            VALUES (%(pipeline_name)s, %(last_success_at)s, %(last_object_id)s,
                    %(full_reconcile_at)s, %(run_id)s, now())
            ON CONFLICT (pipeline_name) DO UPDATE SET
                last_success_at        = GREATEST(s.last_success_at, EXCLUDED.last_success_at),
                last_object_id         = GREATEST(s.last_object_id, EXCLUDED.last_object_id),
                last_full_reconcile_at = GREATEST(s.last_full_reconcile_at,
                                                  EXCLUDED.last_full_reconcile_at),
                last_run_id            = EXCLUDED.last_run_id,
                updated_at             = now()
            """,
            {
                "pipeline_name": self._pipeline,
                "last_success_at": state.last_success_at,
                "last_object_id": state.last_object_id,
                "full_reconcile_at": state.last_full_reconcile_at,
                "run_id": state.last_run_id,
            },
        )


class RunRepository:
    """Append-only run history, on the autocommit control connection."""

    def __init__(self, conn: Connection[DictRow], pipeline_name: str) -> None:
        self._conn = conn
        self._pipeline = pipeline_name

    def start(self, run_id: UUID, plan: RunPlan, trigger: str) -> None:
        """Record an in-flight run so a crashed process leaves a visible trace."""
        self._conn.execute(
            """
            INSERT INTO etl_meta.run_history (
                run_id, pipeline_name, run_mode, trigger_source, status,
                window_start, window_end
            )
            VALUES (%s, %s, %s, %s, 'running', %s, %s)
            """,
            (run_id, self._pipeline, plan.mode.value, trigger, plan.window.start, plan.window.end),
        )

    def finish(self, result: RunResult) -> None:
        """Write the terminal state and row counts.

        The column mapping lives here rather than on ``RunResult``: the model
        should not have to know that ``mode`` is stored as ``run_mode``.
        """
        self._conn.execute(
            """
            UPDATE etl_meta.run_history SET
                status               = %(status)s,
                run_mode             = %(run_mode)s,
                rows_extracted       = %(rows_extracted)s,
                rows_rejected        = %(rows_rejected)s,
                rows_staged          = %(rows_staged)s,
                rows_inserted        = %(rows_inserted)s,
                rows_updated         = %(rows_updated)s,
                rows_soft_deleted    = %(rows_soft_deleted)s,
                source_max_object_id = %(source_max_object_id)s,
                duration_ms          = %(duration_ms)s,
                error_type           = %(error_type)s,
                error_message        = %(error_message)s,
                finished_at          = now()
            WHERE run_id = %(run_id)s
            """,
            {
                "run_id": result.run_id,
                "status": result.status.value,
                "run_mode": result.mode.value,
                "rows_extracted": result.rows_extracted,
                "rows_rejected": result.rows_rejected,
                "rows_staged": result.rows_staged,
                "rows_inserted": result.rows_inserted,
                "rows_updated": result.rows_updated,
                "rows_soft_deleted": result.rows_soft_deleted,
                "source_max_object_id": result.source_max_object_id,
                "duration_ms": result.duration_ms,
                "error_type": result.error_type,
                # An error message is a diagnostic, not a payload store.
                "error_message": (result.error_message or None) and result.error_message[:2000],
            },
        )

    def successful_windows(self, start: datetime, end: datetime) -> list[RunWindow]:
        """Windows already covered by a successful run, for gap detection."""
        rows = self._conn.execute(
            """
            SELECT window_start, window_end FROM etl_meta.run_history
            WHERE pipeline_name = %s AND status = 'success'
              AND window_end > %s AND window_start < %s
            ORDER BY window_start
            """,
            (self._pipeline, start, end),
        ).fetchall()
        return [RunWindow(r["window_start"], r["window_end"]) for r in rows]

    def recent(self, limit: int = 10) -> list[dict[str, Any]]:
        """The most recent runs, newest first."""
        rows = self._conn.execute(
            "SELECT * FROM etl_meta.recent_runs WHERE pipeline_name = %s LIMIT %s",
            (self._pipeline, limit),
        ).fetchall()
        return [dict(r) for r in rows]

    def health(self) -> dict[str, Any] | None:
        """The freshness summary for this pipeline."""
        row = self._conn.execute(
            "SELECT * FROM etl_meta.pipeline_health WHERE pipeline_name = %s",
            (self._pipeline,),
        ).fetchone()
        return dict(row) if row else None


class ChapterRepository:
    """Staging, upsert and soft-delete for the chapters dataset."""

    def __init__(self, conn: Connection[DictRow], pipeline_name: str) -> None:
        self._conn = conn
        self._pipeline = pipeline_name

    def stage(self, run_id: UUID, records: Sequence[ChapterRecord]) -> int:
        """Bulk-load records into staging with COPY and return the row count.

        De-duplicated on ``object_id`` first: the staging primary key would
        otherwise reject a source that served one feature twice across a page
        boundary.
        """
        if not records:
            return 0

        unique = {r.object_id: r for r in records}
        if len(unique) != len(records):
            logger.warning(
                "dropped duplicate OBJECTIDs: received %s, unique %s", len(records), len(unique)
            )

        copy_sql = f"""
            COPY {STAGING} (
                run_id, object_id, chapter_id, chapter_name, city, state,
                longitude, latitude, row_hash, source_payload, extracted_at
            ) FROM STDIN
        """
        with self._conn.cursor() as cur, cur.copy(copy_sql) as copy:
            for r in unique.values():
                copy.write_row(
                    (
                        run_id,
                        r.object_id,
                        r.chapter_id,
                        r.chapter_name,
                        r.city,
                        r.state,
                        r.longitude,
                        r.latitude,
                        r.row_hash,
                        Json(r.source_payload),
                        r.extracted_at,
                    )
                )
        return len(unique)

    def upsert_from_staging(self, run_id: UUID) -> tuple[int, int]:
        """Merge this run's staged rows into the destination.

        Returns ``(inserted, updated)``. Rows whose ``row_hash`` is unchanged are
        skipped by the ``WHERE`` on ``DO UPDATE``, so they appear in neither count
        and do not churn ``updated_at``.
        """
        row = self._conn.execute(
            f"""
            WITH deduped AS (
                -- Highest OBJECTID wins if the source holds two rows for one
                -- chapter_id: the newer feature is the survivor.
                SELECT DISTINCT ON (chapter_id)
                       chapter_id, object_id, chapter_name, city, state,
                       longitude, latitude, row_hash, extracted_at
                FROM {STAGING} WHERE run_id = %(run_id)s
                ORDER BY chapter_id, object_id DESC
            ),
            upserted AS (
                INSERT INTO {DESTINATION} AS t (
                    chapter_id, object_id, chapter_name, city, state, longitude, latitude,
                    row_hash, is_deleted, first_seen_at, last_seen_at, updated_at, last_run_id
                )
                SELECT chapter_id, object_id, chapter_name, city, state, longitude, latitude,
                       row_hash, false, extracted_at, extracted_at, now(), %(run_id)s
                FROM deduped
                ON CONFLICT (chapter_id) DO UPDATE SET
                    object_id    = EXCLUDED.object_id,
                    chapter_name = EXCLUDED.chapter_name,
                    city         = EXCLUDED.city,
                    state        = EXCLUDED.state,
                    longitude    = EXCLUDED.longitude,
                    latitude     = EXCLUDED.latitude,
                    row_hash     = EXCLUDED.row_hash,
                    is_deleted   = false,
                    last_seen_at = EXCLUDED.last_seen_at,
                    updated_at   = now(),
                    last_run_id  = EXCLUDED.last_run_id
                WHERE t.row_hash IS DISTINCT FROM EXCLUDED.row_hash OR t.is_deleted
                -- xmax is 0 on a fresh insert, non-zero on a conflict update.
                RETURNING (xmax = 0) AS was_insert
            )
            SELECT count(*) FILTER (WHERE was_insert)     AS inserted,
                   count(*) FILTER (WHERE NOT was_insert) AS updated
            FROM upserted
            """,
            {"run_id": run_id},
        ).fetchone()
        return (int(row["inserted"]), int(row["updated"])) if row else (0, 0)

    def touch_last_seen(self, run_id: UUID) -> int:
        """Refresh ``last_seen_at`` for every chapter observed in this run.

        Separate from the upsert because unchanged rows are intentionally skipped
        there; freshness still needs to reflect "the source confirmed this row".
        """
        return self._conn.execute(
            f"""
            UPDATE {DESTINATION} t SET last_seen_at = s.seen_at
            FROM (
                SELECT chapter_id, max(extracted_at) AS seen_at
                FROM {STAGING} WHERE run_id = %(run_id)s GROUP BY chapter_id
            ) s
            WHERE t.chapter_id = s.chapter_id AND t.last_seen_at < s.seen_at
            """,
            {"run_id": run_id},
        ).rowcount

    def soft_delete_missing(self, run_id: UUID, states: Sequence[str]) -> int:
        """Mark in-scope chapters absent from this run's snapshot as deleted.

        Only ever called for a full reconcile: after an incremental run staging
        holds a partial slice, so "absent" would mean "unchanged".
        """
        return self._conn.execute(
            f"""
            UPDATE {DESTINATION} t
            SET is_deleted = true, updated_at = now(), last_run_id = %(run_id)s
            WHERE t.state = ANY(%(states)s) AND NOT t.is_deleted
              AND NOT EXISTS (
                  SELECT 1 FROM {STAGING} s
                  WHERE s.run_id = %(run_id)s AND s.chapter_id = t.chapter_id
              )
            """,
            {"run_id": run_id, "states": list(states)},
        ).rowcount

    def record_rejected(self, run_id: UUID, rejected: Sequence[RejectedRecord]) -> None:
        """Quarantine rows that failed validation."""
        if not rejected:
            return
        with self._conn.cursor() as cur:
            cur.executemany(
                """
                INSERT INTO etl_meta.rejected_rows
                    (run_id, pipeline_name, object_id, reason, payload)
                VALUES (%s, %s, %s, %s, %s)
                """,
                [
                    (run_id, self._pipeline, r.object_id, r.reason, Json(r.payload))
                    for r in rejected
                ],
            )

    def purge_staging(self, retention_days: int) -> int:
        """Drop staging rows older than the retention window."""
        if retention_days <= 0:
            return 0
        return self._conn.execute(
            f"DELETE FROM {STAGING} WHERE extracted_at < now() - make_interval(days => %s)",
            (retention_days,),
        ).rowcount

    def freshness_seconds(self, states: Sequence[str]) -> int:
        """Seconds since the source last confirmed the freshest in-scope row.

        Note this reads ``last_seen_at``, not ``updated_at``. These chapters
        genuinely go months without changing, so "when did a row last change"
        is not a freshness signal - "when did we last confirm it against the
        source" is. Logged after every run and alerted on; see
        ``terraform/monitoring.tf``.
        """
        row = self._conn.execute(
            f"""
            SELECT COALESCE(EXTRACT(EPOCH FROM (now() - max(last_seen_at))), 0)::bigint AS age
            FROM {DESTINATION}
            WHERE NOT is_deleted AND state = ANY(%s)
            """,
            (list(states),),
        ).fetchone()
        return int(row["age"]) if row else 0

    def active_count(self, states: Sequence[str]) -> int:
        """Count live chapters in scope; used by the empty-source safety gate."""
        row = self._conn.execute(
            f"SELECT count(*) AS n FROM {DESTINATION} WHERE NOT is_deleted AND state = ANY(%s)",
            (list(states),),
        ).fetchone()
        return int(row["n"]) if row else 0
