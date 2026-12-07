"""End-to-end pipeline tests against a real PostgreSQL instance."""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from datetime import UTC, datetime, timedelta

import psycopg
import pytest
from psycopg.rows import dict_row

from du_chapters.config import RetryPolicy, Settings
from du_chapters.db.connection import advisory_lock_key
from du_chapters.errors import DataQualityError, RetryableSourceError
from du_chapters.models import RunMode, RunRequest, RunStatus, SourceFeature
from du_chapters.pipeline import Pipeline, run_with_retry
from tests.conftest import StubSourceClient, make_feature

pytestmark = pytest.mark.integration

START = datetime(2026, 9, 11, 12, 0, tzinfo=UTC)


def at(hours: float) -> datetime:
    return START + timedelta(hours=hours)


def pipeline(settings: Settings, client: StubSourceClient, when: datetime) -> Pipeline:
    return Pipeline(settings, client=client, clock=lambda: when)


def query(dsn: str, sql: str, params: tuple = ()) -> list[dict]:
    with psycopg.connect(dsn, row_factory=dict_row) as conn:
        return [dict(row) for row in conn.execute(sql, params).fetchall()]


def chapters(dsn: str) -> list[dict]:
    return query(
        dsn,
        "SELECT chapter_id, chapter_name, city, state, is_deleted, row_hash, updated_at"
        " FROM du.university_chapters ORDER BY chapter_id",
    )


def anchor(dsn: str) -> dict:
    """The pipeline_state row. Absent means the test itself is broken."""
    rows = query(dsn, "SELECT * FROM etl_meta.pipeline_state")
    assert rows, "no pipeline_state row; the run never started"
    return rows[0]


def runs(dsn: str) -> list[dict]:
    return query(dsn, "SELECT * FROM etl_meta.run_history ORDER BY started_at")


class TestInitialLoad:
    def test_first_run_is_a_full_load_and_sets_the_anchor(
        self, settings: Settings, stub_client: StubSourceClient, db: str
    ) -> None:
        stub_client.set_features([make_feature(1), make_feature(2)])

        result = pipeline(settings, stub_client, at(0)).run()

        assert result.mode is RunMode.FULL
        assert result.status is RunStatus.SUCCESS
        assert result.rows_inserted == 2
        assert len(chapters(db)) == 2

        state = anchor(db)
        assert state is not None
        assert state["last_object_id"] == 2
        assert state["last_success_at"] == at(0)
        assert state["last_full_reconcile_at"] == at(0)

    def test_coordinates_are_persisted(
        self, settings: Settings, stub_client: StubSourceClient, db: str
    ) -> None:
        stub_client.set_features([make_feature(1, longitude=-121.7405, latitude=38.5449)])
        pipeline(settings, stub_client, at(0)).run()

        row = query(db, "SELECT longitude, latitude FROM du.university_chapters")[0]
        assert row["longitude"] == pytest.approx(-121.7405)
        assert row["latitude"] == pytest.approx(38.5449)

    def test_the_view_exposes_a_coordinate_pair(
        self, settings: Settings, stub_client: StubSourceClient, db: str
    ) -> None:
        stub_client.set_features([make_feature(1)])
        pipeline(settings, stub_client, at(0)).run()

        row = query(db, "SELECT wkt_point FROM du.active_university_chapters")[0]
        assert row["wkt_point"] == "POINT(-121 38)"


class TestIncrementalResume:
    def test_second_run_resumes_from_the_objectid_anchor(
        self, settings: Settings, stub_client: StubSourceClient, db: str
    ) -> None:
        stub_client.set_features([make_feature(1), make_feature(2)])
        pipeline(settings, stub_client, at(0)).run()

        result = pipeline(settings, stub_client, at(1)).run()

        assert result.mode is RunMode.INCREMENTAL
        assert stub_client.calls[-1][1] == 2, "must filter on the stored anchor"
        assert result.rows_extracted == 0

    def test_new_rows_are_picked_up_incrementally(
        self, settings: Settings, stub_client: StubSourceClient, db: str
    ) -> None:
        stub_client.set_features([make_feature(1)])
        pipeline(settings, stub_client, at(0)).run()

        stub_client.set_features([make_feature(1), make_feature(2)])
        result = pipeline(settings, stub_client, at(1)).run()

        assert result.rows_inserted == 1
        assert result.rows_updated == 0
        assert len(chapters(db)) == 2
        assert anchor(db)["last_object_id"] == 2

    def test_rerunning_an_unchanged_source_writes_nothing(
        self, settings: Settings, stub_client: StubSourceClient, db: str
    ) -> None:
        """Idempotency: a no-op run must not churn updated_at."""
        stub_client.set_features([make_feature(1), make_feature(2)])
        pipeline(settings, stub_client, at(0)).run()
        before = chapters(db)

        result = pipeline(settings, stub_client, at(1)).run(RunRequest(mode=RunMode.FULL))

        assert result.rows_inserted == 0
        assert result.rows_updated == 0
        assert [row["updated_at"] for row in chapters(db)] == [row["updated_at"] for row in before]

    def test_the_anchor_advances_every_successful_run(
        self, settings: Settings, stub_client: StubSourceClient, db: str
    ) -> None:
        stub_client.set_features([make_feature(1)])
        pipeline(settings, stub_client, at(0)).run()
        pipeline(settings, stub_client, at(1)).run()

        assert anchor(db)["last_success_at"] == at(1)


class TestReconcile:
    def test_an_edit_is_invisible_to_incremental_but_caught_by_reconcile(
        self, settings: Settings, stub_client: StubSourceClient, db: str
    ) -> None:
        """The documented consequence of a source with no edit timestamp."""
        stub_client.set_features([make_feature(1, name="UC Davis")])
        pipeline(settings, stub_client, at(0)).run()

        stub_client.set_features([make_feature(1, name="UC Davis Aggies")])

        incremental = pipeline(settings, stub_client, at(1)).run()
        assert incremental.mode is RunMode.INCREMENTAL
        assert incremental.rows_updated == 0
        assert chapters(db)[0]["chapter_name"] == "UC Davis"

        reconcile = pipeline(settings, stub_client, at(2)).run(RunRequest(mode=RunMode.FULL))
        assert reconcile.rows_updated == 1
        assert chapters(db)[0]["chapter_name"] == "UC Davis Aggies"

    def test_reconcile_is_scheduled_automatically_once_stale(
        self, settings: Settings, stub_client: StubSourceClient, db: str
    ) -> None:
        stub_client.set_features([make_feature(1)])
        pipeline(settings, stub_client, at(0)).run()

        assert pipeline(settings, stub_client, at(1)).run().mode is RunMode.INCREMENTAL
        assert pipeline(settings, stub_client, at(25)).run().mode is RunMode.FULL

    def test_a_disappearing_row_is_soft_deleted_not_erased(
        self, settings: Settings, stub_client: StubSourceClient, db: str
    ) -> None:
        stub_client.set_features([make_feature(1), make_feature(2)])
        pipeline(settings, stub_client, at(0)).run()

        stub_client.set_features([make_feature(1)])
        result = pipeline(settings, stub_client, at(2)).run(RunRequest(mode=RunMode.FULL))

        assert result.rows_soft_deleted == 1
        rows = chapters(db)
        assert len(rows) == 2, "history is retained"
        assert rows[1]["is_deleted"] is True
        assert len(query(db, "SELECT 1 FROM du.active_university_chapters")) == 1

    def test_a_returning_row_is_undeleted(
        self, settings: Settings, stub_client: StubSourceClient, db: str
    ) -> None:
        stub_client.set_features([make_feature(1), make_feature(2)])
        pipeline(settings, stub_client, at(0)).run()
        stub_client.set_features([make_feature(1)])
        pipeline(settings, stub_client, at(2)).run(RunRequest(mode=RunMode.FULL))

        stub_client.set_features([make_feature(1), make_feature(2)])
        result = pipeline(settings, stub_client, at(4)).run(RunRequest(mode=RunMode.FULL))

        assert result.rows_updated == 1
        assert all(not row["is_deleted"] for row in chapters(db))

    def test_incremental_never_soft_deletes(
        self, settings: Settings, stub_client: StubSourceClient, db: str
    ) -> None:
        """Incremental staging holds a partial slice; absence means nothing."""
        stub_client.set_features([make_feature(1), make_feature(2)])
        pipeline(settings, stub_client, at(0)).run()

        stub_client.set_features([])
        result = pipeline(settings, stub_client, at(1)).run()

        assert result.rows_soft_deleted == 0
        assert all(not row["is_deleted"] for row in chapters(db))


class TestFailureHandling:
    def test_a_failed_run_leaves_the_anchor_untouched(
        self, settings: Settings, stub_client: StubSourceClient, db: str
    ) -> None:
        """The core guarantee: the anchor only moves if the data committed."""
        stub_client.set_features([make_feature(1)])
        pipeline(settings, stub_client, at(0)).run()
        anchor_before = anchor(db)

        class Exploding(StubSourceClient):
            def iter_features(
                self, states: Sequence[str], *, min_object_id: int = 0
            ) -> Iterator[SourceFeature]:
                yield make_feature(99)
                raise RuntimeError("source died mid-scan")

        broken = Exploding([make_feature(1), make_feature(99)])
        with pytest.raises(RuntimeError, match="source died"):
            pipeline(settings, broken, at(1)).run()

        assert anchor(db) == anchor_before
        assert len(chapters(db)) == 1, "partial data must not be published"

    def test_a_failure_is_recorded_in_run_history(
        self, settings: Settings, stub_client: StubSourceClient, db: str
    ) -> None:
        class Exploding(StubSourceClient):
            def iter_features(
                self, states: Sequence[str], *, min_object_id: int = 0
            ) -> Iterator[SourceFeature]:
                raise RuntimeError("upstream on fire")

        with pytest.raises(RuntimeError):
            pipeline(settings, Exploding([]), at(0)).run()

        failed = [row for row in runs(db) if row["status"] == "failed"]
        assert len(failed) == 1
        assert failed[0]["error_type"] == "RuntimeError"
        assert "upstream on fire" in failed[0]["error_message"]

    def test_the_next_run_recovers_from_the_last_good_anchor(
        self, settings: Settings, stub_client: StubSourceClient, db: str
    ) -> None:
        stub_client.set_features([make_feature(1)])
        pipeline(settings, stub_client, at(0)).run()

        class Exploding(StubSourceClient):
            def iter_features(
                self, states: Sequence[str], *, min_object_id: int = 0
            ) -> Iterator[SourceFeature]:
                raise RuntimeError("transient")

        with pytest.raises(RuntimeError):
            pipeline(settings, Exploding([]), at(1)).run()

        stub_client.set_features([make_feature(1), make_feature(2)])
        result = pipeline(settings, stub_client, at(2)).run()

        assert result.rows_inserted == 1
        assert len(chapters(db)) == 2


class TestTransientRecovery:
    def test_a_transient_failure_is_retried_and_the_data_still_lands(
        self, settings: Settings, db: str
    ) -> None:
        """The whole-run retry, end to end against the real database."""

        class FlakyOnce(StubSourceClient):
            # Its own counter: `count_calls` is already incremented by the
            # client.count() the pipeline makes before scanning.
            scans: int = 0

            def iter_features(
                self, states: Sequence[str], *, min_object_id: int = 0
            ) -> Iterator[SourceFeature]:
                self.scans += 1
                if self.scans == 1:
                    raise RetryableSourceError("503 from the source")
                yield from super().iter_features(states, min_object_id=min_object_id)

        client = FlakyOnce([make_feature(1), make_feature(2)])
        result = run_with_retry(
            Pipeline(settings, client, clock=lambda: at(0)),
            RunRequest(),
            RetryPolicy(attempts=3, delay_seconds=0.0),
            sleep=lambda _seconds: None,
        )

        assert result.succeeded
        assert len(chapters(db)) == 2

    def test_each_attempt_is_recorded_separately(self, settings: Settings, db: str) -> None:
        """A retry must not hide the failure it recovered from."""

        class FlakyOnce(StubSourceClient):
            # Its own counter: `count_calls` is already incremented by the
            # client.count() the pipeline makes before scanning.
            scans: int = 0

            def iter_features(
                self, states: Sequence[str], *, min_object_id: int = 0
            ) -> Iterator[SourceFeature]:
                self.scans += 1
                if self.scans == 1:
                    raise RetryableSourceError("503 from the source")
                yield from super().iter_features(states, min_object_id=min_object_id)

        run_with_retry(
            Pipeline(settings, FlakyOnce([make_feature(1)]), clock=lambda: at(0)),
            RunRequest(),
            RetryPolicy(attempts=3, delay_seconds=0.0),
            sleep=lambda _seconds: None,
        )

        assert [row["status"] for row in runs(db)] == ["failed", "success"]

    def test_a_quality_gate_is_not_retried_against_the_database(
        self, settings: Settings, stub_client: StubSourceClient, db: str
    ) -> None:
        stub_client.set_features([make_feature(1), make_feature(2)])
        Pipeline(settings, stub_client, clock=lambda: at(0)).run()

        stub_client.set_features([])
        with pytest.raises(DataQualityError):
            run_with_retry(
                Pipeline(settings, stub_client, clock=lambda: at(2)),
                RunRequest(mode=RunMode.FULL),
                RetryPolicy(attempts=3, delay_seconds=0.0),
                sleep=lambda _seconds: None,
            )

        failures = [row for row in runs(db) if row["status"] == "failed"]
        assert len(failures) == 1, "a refused batch must not be attempted again"


class TestConcurrency:
    def test_an_overlapping_run_is_skipped_not_raced(
        self, settings: Settings, stub_client: StubSourceClient, db: str
    ) -> None:
        stub_client.set_features([make_feature(1)])
        key = advisory_lock_key(settings.pipeline_name)

        holder = psycopg.connect(settings.database.dsn, autocommit=True)
        try:
            holder.execute("SELECT pg_advisory_lock(%s)", (key,))
            result = pipeline(settings, stub_client, at(0)).run()
        finally:
            holder.close()

        assert result.status is RunStatus.SKIPPED
        assert chapters(db) == []
        assert [row["status"] for row in runs(db)] == ["skipped"]


class TestQualityGates:
    def test_a_mostly_invalid_batch_is_refused(
        self, stub_client: StubSourceClient, db: str
    ) -> None:
        settings = Settings(
            database_url=db,
            states="CA",
            pipeline_name="test_pipeline",
            log_level="WARNING",
            max_reject_ratio=0.1,
        )
        stub_client.set_features(
            [make_feature(1), make_feature(2, chapter_id=""), make_feature(3, state=None)]
        )

        with pytest.raises(DataQualityError, match="failed validation"):
            pipeline(settings, stub_client, at(0)).run()

        assert chapters(db) == []

    def test_a_few_bad_rows_are_quarantined_and_the_rest_load(
        self, settings: Settings, stub_client: StubSourceClient, db: str
    ) -> None:
        settings = Settings(
            database_url=db,
            states="CA",
            pipeline_name="test_pipeline",
            log_level="WARNING",
            max_reject_ratio=0.5,
        )
        stub_client.set_features([make_feature(1), make_feature(2, chapter_id="")])

        result = pipeline(settings, stub_client, at(0)).run()

        assert result.rows_inserted == 1
        assert result.rows_rejected == 1
        rejected = query(db, "SELECT object_id, reason FROM etl_meta.rejected_rows")
        assert rejected[0]["object_id"] == 2
        assert "missing chapter id" in rejected[0]["reason"]

    def test_an_empty_source_cannot_wipe_live_data(
        self, settings: Settings, stub_client: StubSourceClient, db: str
    ) -> None:
        """An upstream outage must not be mistaken for "everything was deleted"."""
        stub_client.set_features([make_feature(1), make_feature(2)])
        pipeline(settings, stub_client, at(0)).run()

        stub_client.set_features([])
        with pytest.raises(DataQualityError, match="upstream outage"):
            pipeline(settings, stub_client, at(2)).run(RunRequest(mode=RunMode.FULL))

        assert all(not row["is_deleted"] for row in chapters(db))


class TestDryRun:
    def test_dry_run_commits_nothing(
        self, settings: Settings, stub_client: StubSourceClient, db: str
    ) -> None:
        stub_client.set_features([make_feature(1), make_feature(2)])

        result = pipeline(settings, stub_client, at(0)).run(RunRequest(dry_run=True))

        assert result.rows_inserted == 2, "reports what would have happened"
        assert chapters(db) == []
        assert anchor(db)["last_success_at"] is None

    def test_dry_run_does_not_mark_the_window_as_covered(
        self, settings: Settings, stub_client: StubSourceClient, db: str
    ) -> None:
        """Otherwise backfill --only-missing would skip a window never loaded."""
        stub_client.set_features([make_feature(1)])
        pipeline(settings, stub_client, at(0)).run(RunRequest(dry_run=True))

        assert [row["status"] for row in runs(db)] == ["skipped"]
