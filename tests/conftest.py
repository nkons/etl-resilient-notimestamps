"""Shared fixtures.

Integration tests need a real PostgreSQL. Point ``TEST_DATABASE_URL`` at one
(``docker compose up -d postgres`` provides one) and they run; otherwise they
skip, so ``pytest`` is always usable without Docker.
"""

from __future__ import annotations

import os
from collections.abc import Iterator, Sequence
from datetime import UTC, datetime

import pytest

from du_chapters.config import DatabaseConfig, Settings
from du_chapters.db.connection import connect
from du_chapters.db.migrations import apply_migrations
from du_chapters.models import SourceClient, SourceFeature

FIXED_NOW = datetime(2026, 9, 11, 12, 0, tzinfo=UTC)


@pytest.fixture
def now() -> datetime:
    """A fixed clock, so window arithmetic is deterministic."""
    return FIXED_NOW


@pytest.fixture(scope="session")
def database_url() -> str:
    """DSN for the integration test database, or skip the test."""
    dsn = os.environ.get("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL is not set; skipping integration tests")
    return dsn


@pytest.fixture
def db(database_url: str) -> Iterator[str]:
    """Return a migrated DSN with all pipeline tables emptied.

    Truncating rather than recreating keeps the suite fast while still giving
    each test a clean slate.
    """
    with connect(DatabaseConfig(database_url), autocommit=True) as conn:
        apply_migrations(conn)
        conn.execute(
            """
            TRUNCATE du.university_chapters,
                     du_raw.university_chapters_staging,
                     etl_meta.run_history,
                     etl_meta.pipeline_state,
                     etl_meta.rejected_rows
            """
        )
    yield database_url


@pytest.fixture
def settings(db: str) -> Settings:
    """Settings wired to the integration database."""
    return Settings(
        database_url=db,
        states="CA",
        log_level="WARNING",
        pipeline_name="test_pipeline",
        staging_retention_days=0,
        # Hourly windows keep the backfill tests readable. Production runs daily;
        # test_the_default_window_follows_the_configured_schedule covers that.
        schedule_interval_minutes=60,
    )


def make_feature(
    object_id: int,
    *,
    chapter_id: str | None = None,
    name: str = "Test University",
    city: str | None = "Testville",
    state: str | None = "CA",
    longitude: float | None = -121.0,
    latitude: float | None = 38.0,
) -> SourceFeature:
    """Build a source feature, with every field overridable for negative tests."""
    return SourceFeature(
        object_id=object_id,
        chapter_id=chapter_id if chapter_id is not None else f"CA{object_id:03d}",
        chapter_name=name,
        city=city,
        state=state,
        longitude=longitude,
        latitude=latitude,
        raw={"attributes": {"OBJECTID": object_id}},
    )


class StubSourceClient:
    """In-memory stand-in for the real source client.

    The ``_: SourceClient`` assertion below is the point: without it this class
    only matched by duck typing, so a signature change in the real client left
    the fake silently wrong while every test still passed.

    Records the states and ``min_object_id`` of each call, so tests can assert
    that incremental runs really did use the anchor.
    """

    def __init__(self, features: list[SourceFeature] | None = None) -> None:
        self.features: list[SourceFeature] = features or []
        self.calls: list[tuple[Sequence[str], int]] = []
        self.count_calls = 0

    def set_features(self, features: list[SourceFeature]) -> None:
        self.features = features

    def count(self, states: Sequence[str]) -> int:
        self.count_calls += 1
        return len(self.features)

    def iter_features(
        self, states: Sequence[str], *, min_object_id: int = 0
    ) -> Iterator[SourceFeature]:
        self.calls.append((states, min_object_id))
        for feature in sorted(self.features, key=lambda f: f.object_id):
            if feature.object_id > min_object_id:
                yield feature


# Type-checked at module scope: the fake must satisfy the port the pipeline
# depends on, or `mypy src tests` fails.
_: SourceClient = StubSourceClient()


@pytest.fixture
def stub_client() -> StubSourceClient:
    return StubSourceClient()
