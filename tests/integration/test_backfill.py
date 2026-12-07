"""Backfill behaviour against a real database."""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from datetime import UTC, datetime, timedelta

import psycopg
import pytest
from psycopg.rows import dict_row

from du_chapters.backfill import Backfiller, BackfillRequest
from du_chapters.config import Settings
from du_chapters.errors import DUChaptersError
from du_chapters.models import RunMode, SourceFeature
from du_chapters.pipeline import Pipeline
from tests.conftest import StubSourceClient, make_feature

pytestmark = pytest.mark.integration

START = datetime(2026, 9, 11, 0, 0, tzinfo=UTC)


def at(hours: float) -> datetime:
    return START + timedelta(hours=hours)


def query(dsn: str, sql: str) -> list[dict]:
    with psycopg.connect(dsn, row_factory=dict_row) as conn:
        return [dict(row) for row in conn.execute(sql).fetchall()]


def backfiller(settings: Settings, client: StubSourceClient, when: datetime) -> Backfiller:
    return Backfiller(settings, Pipeline(settings, client=client, clock=lambda: when))


class TestPlanning:
    def test_splits_the_period_into_scheduled_windows(
        self, settings: Settings, stub_client: StubSourceClient
    ) -> None:
        planned, covered = backfiller(settings, stub_client, at(6)).plan(
            BackfillRequest(start=at(0), end=at(4), only_missing=False)
        )
        assert len(planned) == 4
        assert covered == 0
        assert planned[0].start == at(0)
        assert planned[-1].end == at(4)

    def test_the_default_window_follows_the_configured_schedule(
        self, db: str, stub_client: StubSourceClient
    ) -> None:
        """Shipped default is daily, so one window covers a day."""
        daily = Settings(database_url=db, states="CA", pipeline_name="test_pipeline")
        assert daily.schedule.interval == timedelta(days=1)

        planned, _ = Backfiller(daily, Pipeline(daily, stub_client, clock=lambda: at(60))).plan(
            BackfillRequest(start=at(0), end=at(48), only_missing=False)
        )

        assert len(planned) == 2, "two days"

    def test_a_custom_window_size_is_respected(
        self, settings: Settings, stub_client: StubSourceClient
    ) -> None:
        planned, _ = backfiller(settings, stub_client, at(6)).plan(
            BackfillRequest(start=at(0), end=at(6), step=timedelta(hours=2), only_missing=False)
        )
        assert len(planned) == 3

    def test_only_missing_skips_windows_already_covered(
        self, settings: Settings, stub_client: StubSourceClient
    ) -> None:
        stub_client.set_features([make_feature(1)])
        # A normal run covers [epoch -> at(1)), which subsumes the 00:00 window.
        Pipeline(settings, client=stub_client, clock=lambda: at(1)).run()

        planned, covered = backfiller(settings, stub_client, at(6)).plan(
            BackfillRequest(start=at(0), end=at(3), only_missing=True)
        )

        assert covered == 1
        assert [w.start for w in planned] == [at(1), at(2)]

    def test_an_inverted_period_is_rejected(
        self, settings: Settings, stub_client: StubSourceClient
    ) -> None:
        with pytest.raises(DUChaptersError, match="must be after"):
            backfiller(settings, stub_client, at(6)).plan(BackfillRequest(start=at(4), end=at(1)))


class TestExecution:
    def test_each_window_is_recorded_against_its_own_period(
        self, settings: Settings, stub_client: StubSourceClient, db: str
    ) -> None:
        stub_client.set_features([make_feature(1), make_feature(2)])

        report = backfiller(settings, stub_client, at(6)).execute(
            BackfillRequest(start=at(0), end=at(3), only_missing=False)
        )

        assert len(report.results) == 3
        assert report.succeeded

        recorded = query(
            db,
            "SELECT window_start, window_end, run_mode FROM etl_meta.run_history"
            " WHERE status = 'success' ORDER BY window_start",
        )
        assert [row["window_start"] for row in recorded] == [at(0), at(1), at(2)]
        assert {row["run_mode"] for row in recorded} == {"backfill"}

    def test_backfill_upserts_and_is_idempotent(
        self, settings: Settings, stub_client: StubSourceClient, db: str
    ) -> None:
        stub_client.set_features([make_feature(1), make_feature(2)])
        runner = backfiller(settings, stub_client, at(6))

        first = runner.execute(BackfillRequest(start=at(0), end=at(2), only_missing=False))
        second = runner.execute(BackfillRequest(start=at(0), end=at(2), only_missing=False))

        assert first.rows_inserted == 2
        assert second.rows_inserted == 0
        assert second.rows_updated == 0
        assert len(query(db, "SELECT 1 FROM du.university_chapters")) == 2

    def test_rerunning_with_only_missing_does_nothing(
        self, settings: Settings, stub_client: StubSourceClient
    ) -> None:
        stub_client.set_features([make_feature(1)])
        runner = backfiller(settings, stub_client, at(6))
        runner.execute(BackfillRequest(start=at(0), end=at(3), only_missing=False))

        report = runner.execute(BackfillRequest(start=at(0), end=at(3), only_missing=True))

        assert report.planned == []
        assert report.skipped_already_covered == 3

    def test_backfill_scans_fully_and_ignores_the_objectid_anchor(
        self, settings: Settings, stub_client: StubSourceClient
    ) -> None:
        """A historical replay must not inherit the live incremental cursor."""
        stub_client.set_features([make_feature(1), make_feature(2)])
        Pipeline(settings, client=stub_client, clock=lambda: at(1)).run()

        backfiller(settings, stub_client, at(6)).execute(
            BackfillRequest(start=at(2), end=at(3), only_missing=False)
        )

        assert stub_client.calls[-1][1] == 0, "backfill must start from OBJECTID 0"

    def test_backfill_never_soft_deletes(
        self, settings: Settings, stub_client: StubSourceClient, db: str
    ) -> None:
        """A historical window has no authority over what is live today."""
        stub_client.set_features([make_feature(1), make_feature(2)])
        Pipeline(settings, client=stub_client, clock=lambda: at(1)).run()

        stub_client.set_features([make_feature(1)])
        report = backfiller(settings, stub_client, at(6)).execute(
            BackfillRequest(start=at(2), end=at(3), only_missing=False)
        )

        assert report.results[0].rows_soft_deleted == 0
        assert query(db, "SELECT 1 FROM du.active_university_chapters") != []
        assert len(query(db, "SELECT 1 FROM du.active_university_chapters")) == 2

    def test_the_anchor_is_left_alone_by_default(
        self, settings: Settings, stub_client: StubSourceClient, db: str
    ) -> None:
        stub_client.set_features([make_feature(1)])
        Pipeline(settings, client=stub_client, clock=lambda: at(5)).run()
        before = query(db, "SELECT last_success_at FROM etl_meta.pipeline_state")[0]

        backfiller(settings, stub_client, at(6)).execute(
            BackfillRequest(start=at(1), end=at(2), only_missing=False)
        )

        after = query(db, "SELECT last_success_at FROM etl_meta.pipeline_state")[0]
        assert after == before

    def test_advancing_the_anchor_can_never_move_it_backwards(
        self, settings: Settings, stub_client: StubSourceClient, db: str
    ) -> None:
        """GREATEST protects the anchor even when explicitly opted in."""
        stub_client.set_features([make_feature(1)])
        Pipeline(settings, client=stub_client, clock=lambda: at(5)).run()

        backfiller(settings, stub_client, at(6)).execute(
            BackfillRequest(start=at(1), end=at(2), only_missing=False, advance_watermark=True)
        )

        state = query(db, "SELECT last_success_at FROM etl_meta.pipeline_state")[0]
        assert state["last_success_at"] == at(5)

    def test_a_failing_window_stops_the_run_by_default(self, settings: Settings, db: str) -> None:
        class Exploding(StubSourceClient):
            def iter_features(
                self, states: Sequence[str], *, min_object_id: int = 0
            ) -> Iterator[SourceFeature]:
                raise RuntimeError("boom")

        with pytest.raises(RuntimeError):
            backfiller(settings, Exploding([]), at(6)).execute(
                BackfillRequest(start=at(0), end=at(3), only_missing=False)
            )

        assert len(query(db, "SELECT 1 FROM etl_meta.run_history WHERE status='failed'")) == 1

    def test_continue_on_error_reports_every_failure(self, settings: Settings, db: str) -> None:
        class Exploding(StubSourceClient):
            def iter_features(
                self, states: Sequence[str], *, min_object_id: int = 0
            ) -> Iterator[SourceFeature]:
                raise RuntimeError("boom")

        report = backfiller(settings, Exploding([]), at(6)).execute(
            BackfillRequest(start=at(0), end=at(3), only_missing=False, continue_on_error=True)
        )

        assert not report.succeeded
        assert len(report.failures) == 3

    def test_dry_run_leaves_the_windows_uncovered(
        self, settings: Settings, stub_client: StubSourceClient
    ) -> None:
        stub_client.set_features([make_feature(1)])
        runner = backfiller(settings, stub_client, at(6))
        runner.execute(BackfillRequest(start=at(0), end=at(2), only_missing=False, dry_run=True))

        planned, covered = runner.plan(BackfillRequest(start=at(0), end=at(2), only_missing=True))
        assert covered == 0
        assert len(planned) == 2


class TestBackfillMode:
    def test_runs_are_labelled_as_backfill(
        self, settings: Settings, stub_client: StubSourceClient
    ) -> None:
        stub_client.set_features([make_feature(1)])
        report = backfiller(settings, stub_client, at(6)).execute(
            BackfillRequest(start=at(0), end=at(1), only_missing=False)
        )
        assert report.results[0].mode is RunMode.BACKFILL
