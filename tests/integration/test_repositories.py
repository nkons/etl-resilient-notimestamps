"""SQL-level tests for the repositories and migration runner."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from psycopg import Connection
from psycopg.rows import DictRow

from du_chapters.config import DatabaseConfig
from du_chapters.db.connection import advisory_lock_key, connect, try_advisory_lock
from du_chapters.db.migrations import apply_migrations
from du_chapters.db.repositories import ChapterRepository, StateRepository
from du_chapters.errors import MigrationError
from du_chapters.models import ChapterRecord, PipelineState

pytestmark = pytest.mark.integration

NOW = datetime(2026, 9, 11, 12, 0, tzinfo=UTC)


def one(conn: Connection[DictRow], sql: str, params: tuple = ()) -> DictRow:
    """Fetch a row that must exist. Absent means the test itself is wrong."""
    row = conn.execute(sql, params).fetchone()
    assert row is not None, f"expected a row from: {sql}"
    return row


def record(
    object_id: int,
    *,
    chapter_id: str | None = None,
    name: str = "Test University",
    city: str | None = "Testville",
    extracted_at: datetime = NOW,
) -> ChapterRecord:
    cid = chapter_id or f"CA{object_id:03d}"
    return ChapterRecord(
        object_id=object_id,
        chapter_id=cid,
        chapter_name=name,
        city=city,
        state="CA",
        longitude=-121.0,
        latitude=38.0,
        source_payload={"attributes": {"OBJECTID": object_id}},
        extracted_at=extracted_at,
    )


class TestUpsert:
    def test_counts_inserts_and_updates_separately(self, db: str) -> None:
        with connect(DatabaseConfig(db), autocommit=True) as conn:
            repo = ChapterRepository(conn, "test")

            run_a = uuid4()
            with conn.transaction():
                repo.stage(run_a, [record(1), record(2)])
                assert repo.upsert_from_staging(run_a) == (2, 0)

            run_b = uuid4()
            with conn.transaction():
                repo.stage(run_b, [record(1, name="Renamed"), record(3)])
                assert repo.upsert_from_staging(run_b) == (1, 1)

    def test_unchanged_rows_are_skipped_entirely(self, db: str) -> None:
        with connect(DatabaseConfig(db), autocommit=True) as conn:
            repo = ChapterRepository(conn, "test")

            run_a = uuid4()
            with conn.transaction():
                repo.stage(run_a, [record(1)])
                repo.upsert_from_staging(run_a)

            before = one(conn, "SELECT updated_at FROM du.university_chapters")["updated_at"]

            run_b = uuid4()
            with conn.transaction():
                repo.stage(run_b, [record(1)])
                assert repo.upsert_from_staging(run_b) == (0, 0)

            after = one(conn, "SELECT updated_at FROM du.university_chapters")["updated_at"]

        assert before == after, "a no-op run must not touch updated_at"

    def test_duplicate_chapter_ids_resolve_to_the_highest_object_id(self, db: str) -> None:
        """The source is a view; nothing guarantees ChapterID is unique."""
        with connect(DatabaseConfig(db), autocommit=True) as conn:
            repo = ChapterRepository(conn, "test")
            run = uuid4()
            with conn.transaction():
                repo.stage(
                    run,
                    [
                        record(1, chapter_id="CA001", name="Older"),
                        record(9, chapter_id="CA001", name="Newer"),
                    ],
                )
                inserted, _ = repo.upsert_from_staging(run)

            row = one(conn, "SELECT chapter_name, object_id FROM du.university_chapters")

        assert inserted == 1
        assert row["chapter_name"] == "Newer"
        assert row["object_id"] == 9

    def test_duplicate_object_ids_are_dropped_before_staging(self, db: str) -> None:
        with connect(DatabaseConfig(db), autocommit=True) as conn:
            repo = ChapterRepository(conn, "test")
            run = uuid4()
            with conn.transaction():
                staged = repo.stage(run, [record(1), record(1)])
        assert staged == 1

    def test_first_seen_at_is_preserved_across_updates(self, db: str) -> None:
        with connect(DatabaseConfig(db), autocommit=True) as conn:
            repo = ChapterRepository(conn, "test")

            run_a = uuid4()
            with conn.transaction():
                repo.stage(run_a, [record(1, extracted_at=NOW)])
                repo.upsert_from_staging(run_a)

            run_b = uuid4()
            later = NOW + timedelta(days=1)
            with conn.transaction():
                repo.stage(run_b, [record(1, name="Renamed", extracted_at=later)])
                repo.upsert_from_staging(run_b)

            row = one(conn, "SELECT first_seen_at, last_seen_at FROM du.university_chapters")

        assert row["first_seen_at"] == NOW
        assert row["last_seen_at"] == later


class TestFreshness:
    def test_last_seen_advances_even_when_nothing_changed(self, db: str) -> None:
        """Freshness means "the source confirmed this row", not "it changed"."""
        with connect(DatabaseConfig(db), autocommit=True) as conn:
            repo = ChapterRepository(conn, "test")

            run_a = uuid4()
            with conn.transaction():
                repo.stage(run_a, [record(1, extracted_at=NOW)])
                repo.upsert_from_staging(run_a)
            first = one(conn, "SELECT last_seen_at, updated_at FROM du.university_chapters")

            later = NOW + timedelta(hours=1)
            run_b = uuid4()
            with conn.transaction():
                repo.stage(run_b, [record(1, extracted_at=later)])
                repo.upsert_from_staging(run_b)
                touched = repo.touch_last_seen(run_b)

            row = one(conn, "SELECT last_seen_at, updated_at FROM du.university_chapters")

        assert touched == 1
        assert row["last_seen_at"] == later
        assert row["last_seen_at"] != first["last_seen_at"], "freshness advanced"
        # Compared against the earlier reading, not wall time: updated_at is set
        # by the database clock, so comparing it to a fixed fake timestamp makes
        # the test pass or fail depending on the time of day.
        assert row["updated_at"] == first["updated_at"], "updated_at still means 'changed'"


class TestFreshnessSignal:
    def test_reports_age_of_the_most_recently_confirmed_row(self, db: str) -> None:
        with connect(DatabaseConfig(db), autocommit=True) as conn:
            repo = ChapterRepository(conn, "test")
            run = uuid4()
            with conn.transaction():
                repo.stage(run, [record(1, extracted_at=datetime.now(UTC) - timedelta(hours=3))])
                repo.upsert_from_staging(run)

            age = repo.freshness_seconds(["CA"])

        assert 3 * 3600 - 60 < age < 3 * 3600 + 60

    def test_tracks_last_seen_not_last_changed(self, db: str) -> None:
        """The dataset can go months unchanged; that is not staleness."""
        with connect(DatabaseConfig(db), autocommit=True) as conn:
            repo = ChapterRepository(conn, "test")

            old = uuid4()
            with conn.transaction():
                repo.stage(old, [record(1, extracted_at=datetime.now(UTC) - timedelta(days=90))])
                repo.upsert_from_staging(old)

            # Same content, seen again just now: unchanged, but fresh.
            now_run = uuid4()
            with conn.transaction():
                repo.stage(now_run, [record(1, extracted_at=datetime.now(UTC))])
                inserted, updated = repo.upsert_from_staging(now_run)
                repo.touch_last_seen(now_run)

            age = repo.freshness_seconds(["CA"])

        assert (inserted, updated) == (0, 0), "nothing changed"
        assert age < 60, "but the row was confirmed just now"

    def test_an_empty_table_reports_zero(self, db: str) -> None:
        with connect(DatabaseConfig(db), autocommit=True) as conn:
            assert ChapterRepository(conn, "test").freshness_seconds(["CA"]) == 0


class TestStagingRetention:
    def test_purge_removes_only_expired_rows(self, db: str) -> None:
        with connect(DatabaseConfig(db), autocommit=True) as conn:
            repo = ChapterRepository(conn, "test")
            with conn.transaction():
                repo.stage(uuid4(), [record(1, extracted_at=NOW - timedelta(days=30))])
                repo.stage(uuid4(), [record(2, extracted_at=datetime.now(UTC))])
                purged = repo.purge_staging(retention_days=7)

            remaining = one(conn, "SELECT count(*) AS n FROM du_raw.university_chapters_staging")[
                "n"
            ]

        assert purged == 1
        assert remaining == 1

    def test_zero_retention_disables_purging(self, db: str) -> None:
        with connect(DatabaseConfig(db), autocommit=True) as conn:
            repo = ChapterRepository(conn, "test")
            with conn.transaction():
                repo.stage(uuid4(), [record(1, extracted_at=NOW - timedelta(days=99))])
                assert repo.purge_staging(retention_days=0) == 0


class TestStateRepository:
    def test_first_read_seeds_an_empty_anchor(self, db: str) -> None:
        with connect(DatabaseConfig(db), autocommit=True) as conn:
            state = StateRepository(conn, "brand_new").get_or_create()
        assert state.last_success_at is None
        assert state.last_object_id == 0

    def test_the_anchor_is_monotonic(self, db: str) -> None:
        """An out-of-order write must never rewind the anchor."""
        with connect(DatabaseConfig(db), autocommit=True) as conn:
            repo = StateRepository(conn, "p")
            repo.get_or_create()
            repo.advance(
                PipelineState(
                    "p",
                    last_success_at=NOW,
                    last_object_id=100,
                    last_run_id=uuid4(),
                )
            )
            repo.advance(
                PipelineState(
                    "p",
                    last_success_at=NOW - timedelta(days=1),
                    last_object_id=5,
                    last_run_id=uuid4(),
                )
            )
            state = repo.get_or_create()

        assert state.last_success_at == NOW
        assert state.last_object_id == 100

    def test_omitting_the_reconcile_timestamp_leaves_it_intact(self, db: str) -> None:
        with connect(DatabaseConfig(db), autocommit=True) as conn:
            repo = StateRepository(conn, "p")
            repo.get_or_create()
            repo.advance(
                PipelineState(
                    "p",
                    last_success_at=NOW,
                    last_object_id=1,
                    last_full_reconcile_at=NOW,
                    last_run_id=uuid4(),
                )
            )
            repo.advance(
                PipelineState(
                    "p",
                    last_success_at=NOW + timedelta(hours=1),
                    last_object_id=2,
                    last_full_reconcile_at=None,
                    last_run_id=uuid4(),
                )
            )
            state = repo.get_or_create()

        assert state.last_full_reconcile_at == NOW


class TestAdvisoryLock:
    def test_the_key_is_stable_across_processes(self) -> None:
        """Must not depend on PYTHONHASHSEED."""
        assert advisory_lock_key("du_university_chapters") == advisory_lock_key(
            "du_university_chapters"
        )
        assert advisory_lock_key("a") != advisory_lock_key("b")

    def test_a_second_holder_is_refused_then_admitted_after_release(self, db: str) -> None:
        with (
            connect(DatabaseConfig(db), autocommit=True) as first,
            connect(DatabaseConfig(db), autocommit=True) as second,
        ):
            with try_advisory_lock(first, "pipe") as acquired:
                assert acquired
                with try_advisory_lock(second, "pipe") as blocked:
                    assert not blocked

            with try_advisory_lock(second, "pipe") as acquired_after:
                assert acquired_after


class TestMigrations:
    def test_applying_twice_is_a_no_op(self, db: str) -> None:
        with connect(DatabaseConfig(db), autocommit=True) as conn:
            assert apply_migrations(conn) == []

    def test_an_edited_migration_is_reported_not_ignored(self, db: str, tmp_path: Path) -> None:
        migration = tmp_path / "900_temp.sql"
        migration.write_text("SELECT 1;")

        with connect(DatabaseConfig(db), autocommit=True) as conn:
            assert apply_migrations(conn, directory=tmp_path) == ["900_temp"]

            migration.write_text("SELECT 2;")
            with pytest.raises(MigrationError, match="has changed"):
                apply_migrations(conn, directory=tmp_path)

            conn.execute("DELETE FROM etl_meta.schema_migrations WHERE version = '900_temp'")
