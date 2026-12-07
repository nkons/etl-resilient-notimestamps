"""Pipeline orchestration.

One run, end to end:

1. Take an advisory lock, so a slow run and the next scheduled run cannot overlap.
2. Read the anchor and plan the run (incremental vs full reconcile).
3. Extract and validate **outside** any write transaction, so the database is not
   holding a transaction open across network I/O.
4. Apply the data quality gates.
5. In a *single* transaction: stage, upsert, soft-delete, advance the anchor.

Step 5 is why the anchor is trustworthy. It moves if and only if the data it
describes is committed, so a crash anywhere leaves the next run resuming from the
last genuinely successful point.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import NamedTuple
from uuid import UUID, uuid4

from psycopg import Connection
from psycopg.rows import DictRow

from du_chapters.config import RetryPolicy, Settings
from du_chapters.db.connection import connect, try_advisory_lock
from du_chapters.db.repositories import ChapterRepository, RunRepository, StateRepository
from du_chapters.errors import DataQualityError, is_retryable
from du_chapters.models import (
    PipelineState,
    RunMode,
    RunPlan,
    RunRequest,
    RunResult,
    RunStatus,
    RunWindow,
    SourceClient,
    TransformResult,
)
from du_chapters.transform import transform_features
from du_chapters.windows import plan_run

logger = logging.getLogger(__name__)


class _Rollback(Exception):
    """Internal sentinel that aborts the write transaction in dry-run mode."""


class _Counts(NamedTuple):
    """Row counts produced by the load step."""

    staged: int = 0
    inserted: int = 0
    updated: int = 0
    soft_deleted: int = 0


def utcnow() -> datetime:
    """Current time, timezone-aware. Injected so tests can control the clock."""
    return datetime.now(UTC)


@dataclass(slots=True)
class _Run:
    """State for one execution, assembled once and passed around as a unit."""

    id: UUID
    request: RunRequest
    plan: RunPlan
    anchor: PipelineState
    conn: Connection[DictRow]
    state: StateRepository
    chapters: ChapterRepository
    started: float

    @property
    def mode(self) -> RunMode:
        return self.plan.mode

    @property
    def window(self) -> RunWindow:
        return self.plan.window

    @property
    def elapsed_ms(self) -> int:
        return int((time.monotonic() - self.started) * 1000)


class Pipeline:
    """Runs the DU university chapters ETL."""

    def __init__(
        self,
        settings: Settings,
        client: SourceClient,
        *,
        clock: Callable[[], datetime] = utcnow,
    ) -> None:
        self.settings = settings
        self.client = client
        self._clock = clock

    def run(self, request: RunRequest | None = None) -> RunResult:
        """Execute one run."""
        s = self.settings
        request = request or RunRequest()

        # Two connections: the control one records run history even when the data
        # transaction rolls back. Both are autocommit with writes in explicit
        # `transaction()` blocks - on a non-autocommit connection the first read
        # opens an implicit transaction, which would silently demote the load
        # block to a savepoint of it and commit nothing.
        with (
            connect(s.database, autocommit=True) as control_conn,
            connect(s.database, autocommit=True) as data_conn,
        ):
            runs = RunRepository(control_conn, s.pipeline_name)
            with try_advisory_lock(control_conn, s.pipeline_name) as acquired:
                if not acquired:
                    return self._skipped(request, runs)
                return self._start(request, runs, data_conn)

    def _start(
        self, request: RunRequest, runs: RunRepository, conn: Connection[DictRow]
    ) -> RunResult:
        """Record the run, execute it, and report the outcome either way."""
        run = self._plan(request, conn)
        runs.start(run.id, run.plan, request.trigger)

        try:
            result = self._execute(run)
        except Exception as exc:
            # Recorded on the autocommit control connection, so the failure
            # survives the rollback of the data transaction.
            runs.finish(self._failure(run, exc))
            logger.error("run %s failed: %s: %s", run.id, type(exc).__name__, exc, exc_info=True)
            raise

        runs.finish(result)
        logger.info(
            "run %s %s: extracted=%s inserted=%s updated=%s deleted=%s rejected=%s in %sms",
            run.id,
            "succeeded" if result.succeeded else "dry run complete",
            result.rows_extracted,
            result.rows_inserted,
            result.rows_updated,
            result.rows_soft_deleted,
            result.rows_rejected,
            result.duration_ms,
        )
        return result

    def _plan(self, request: RunRequest, conn: Connection[DictRow]) -> _Run:
        """Read the anchor, decide what this run covers, and assemble its state."""
        s = self.settings
        state_repo = StateRepository(conn, s.pipeline_name)
        anchor = state_repo.get_or_create()

        plan = plan_run(self._clock(), anchor, request.mode, s.schedule)
        if request.window is not None:
            # Backfill supplies the historical window it is replaying.
            plan = RunPlan(plan.mode, plan.reason, request.window)

        run = _Run(
            id=uuid4(),
            request=request,
            plan=plan,
            anchor=anchor,
            conn=conn,
            state=state_repo,
            chapters=ChapterRepository(conn, s.pipeline_name),
            started=time.monotonic(),
        )
        logger.info(
            "run %s starting: mode=%s reason=%s trigger=%s window=%s anchor=%s dry_run=%s",
            run.id,
            plan.mode.value,
            plan.reason,
            request.trigger,
            plan.window,
            anchor.last_object_id,
            request.dry_run,
        )
        return run

    @staticmethod
    def _failure(run: _Run, exc: BaseException) -> RunResult:
        """The run-history record for a run that raised."""
        return RunResult(
            run_id=run.id,
            mode=run.mode,
            status=RunStatus.FAILED,
            window=run.window,
            duration_ms=run.elapsed_ms,
            error_type=type(exc).__name__,
            error_message=str(exc),
        )

    def _execute(self, run: _Run) -> RunResult:
        """Extract, validate, gate, then commit."""
        s = self.settings

        # Incremental runs filter server-side on the OBJECTID anchor; reconciles
        # and backfills deliberately re-read everything in scope.
        min_object_id = 0 if run.mode.is_full_scan else run.anchor.last_object_id

        expected = self.client.count(s.state_codes)
        logger.info("source reports %s rows in scope for %s", expected, ",".join(s.state_codes))

        extracted_at = self._clock()
        features = list(self.client.iter_features(s.state_codes, min_object_id=min_object_id))
        transformed = transform_features(
            features, extracted_at=extracted_at, allowed_states=s.state_codes
        )

        if run.mode.is_full_scan and len(features) != expected:
            # Not fatal: the layer can change between the count and the scan.
            logger.warning("count mismatch: expected %s, received %s", expected, len(features))

        max_object_id = max((f.object_id for f in features), default=0) or run.anchor.last_object_id

        self._check_quality(run, transformed)
        counts = self._commit(run, transformed, max_object_id)

        if not run.request.dry_run:
            # Parsed by a log-based metric into the table-staleness alert, so the
            # `freshness_seconds=` token is load-bearing: see
            # terraform/monitoring.tf before changing this line.
            logger.info(
                "destination freshness_seconds=%s",
                run.chapters.freshness_seconds(s.state_codes),
            )

        return RunResult(
            run_id=run.id,
            mode=run.mode,
            # A dry run is not a run of record. Marking it 'success' would make
            # backfill gap detection believe this window was already covered.
            status=RunStatus.SKIPPED if run.request.dry_run else RunStatus.SUCCESS,
            window=run.window,
            rows_extracted=len(features),
            rows_rejected=len(transformed.rejected),
            rows_staged=counts.staged,
            rows_inserted=counts.inserted,
            rows_updated=counts.updated,
            rows_soft_deleted=counts.soft_deleted,
            source_max_object_id=max_object_id or None,
            duration_ms=run.elapsed_ms,
            error_message=(
                "dry run: all changes were rolled back" if run.request.dry_run else None
            ),
        )

    def _check_quality(self, run: _Run, transformed: TransformResult) -> None:
        """Refuse to publish a batch that looks structurally wrong."""
        gates = self.settings.gates

        if transformed.reject_ratio > gates.max_reject_ratio:
            raise DataQualityError(
                f"{len(transformed.rejected)}/{transformed.total} rows failed validation "
                f"({transformed.reject_ratio:.1%}), above the {gates.max_reject_ratio:.1%} "
                "threshold. Nothing was published."
            )

        # A reconcile seeing an empty source would soft-delete the whole table.
        # Far more likely: the upstream service is broken.
        if run.mode.is_full_scan and len(transformed.records) < gates.min_reconcile_rows:
            existing = run.chapters.active_count(self.settings.state_codes)
            if existing > 0:
                raise DataQualityError(
                    f"full reconcile returned {len(transformed.records)} rows while "
                    f"{existing} are currently active. Treating as an upstream outage "
                    "and aborting rather than soft-deleting live data."
                )

    def _commit(self, run: _Run, transformed: TransformResult, max_object_id: int) -> _Counts:
        """Stage, merge and advance the anchor as one atomic unit."""
        s = self.settings
        counts = _Counts()

        try:
            with run.conn.transaction():
                staged = run.chapters.stage(run.id, transformed.records)
                run.chapters.record_rejected(run.id, transformed.rejected)

                inserted, updated = run.chapters.upsert_from_staging(run.id)
                run.chapters.touch_last_seen(run.id)

                deleted = (
                    run.chapters.soft_delete_missing(run.id, s.state_codes)
                    if run.mode is RunMode.FULL
                    else 0
                )
                counts = _Counts(staged, inserted, updated, deleted)

                if run.request.advance_watermark:
                    run.state.advance(
                        PipelineState(
                            pipeline_name=s.pipeline_name,
                            last_success_at=run.window.end,
                            last_object_id=max_object_id,
                            last_full_reconcile_at=(
                                run.window.end if run.mode is RunMode.FULL else None
                            ),
                            last_run_id=run.id,
                        )
                    )

                if purged := run.chapters.purge_staging(s.staging_retention_days):
                    logger.info("purged %s expired staging rows", purged)

                if run.request.dry_run:
                    raise _Rollback
        except _Rollback:
            logger.warning("dry run rolled back: %s", counts)

        return counts

    def _skipped(self, request: RunRequest, runs: RunRepository) -> RunResult:
        """Another run holds the lock; record the skip and exit successfully."""
        run_id = uuid4()
        now = self._clock()
        plan = RunPlan(
            mode=RunMode.INCREMENTAL,
            reason="locked",
            window=request.window or RunWindow(now, now),
        )
        result = RunResult(
            run_id=run_id,
            mode=plan.mode,
            status=RunStatus.SKIPPED,
            window=plan.window,
            error_type="PipelineLocked",
            error_message="another run of this pipeline is already in progress",
        )
        runs.start(run_id, plan, "lock")
        runs.finish(result)
        logger.warning("run %s skipped: another run is already in progress", run_id)
        return result


def run_with_retry(
    pipeline: Pipeline,
    request: RunRequest,
    policy: RetryPolicy,
    *,
    sleep: Callable[[float], None] = time.sleep,
) -> RunResult:
    """Run the pipeline, retrying the *whole run* on a transient failure.

    This sits above the per-request retries in the HTTP and database layers, and
    catches what they cannot: a failure part way through a run that a fresh
    attempt would get past. Each attempt is a separate run, so every one appears
    in ``run_history`` with its own error rather than being collapsed into one.

    A run skipped because another holds the lock is not a failure and is not
    retried. Neither is anything :func:`is_retryable` rejects - a data quality
    gate or bad configuration fails identically next time, so retrying would only
    delay the alert.
    """
    attempt = 0
    while True:
        attempt += 1
        try:
            return pipeline.run(request)
        except Exception as exc:
            if attempt >= policy.attempts or not is_retryable(exc):
                raise
            delay = policy.delay_for(attempt)
            logger.warning(
                "run attempt %s/%s failed (%s: %s); retrying in %.1fs",
                attempt,
                policy.attempts,
                type(exc).__name__,
                exc,
                delay,
            )
            sleep(delay)
