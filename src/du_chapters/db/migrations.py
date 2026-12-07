"""Forward-only SQL migration runner.

Deliberately not Alembic: the schema is authored in SQL, there are no ORM models
to autogenerate from, and shipping ~60 lines here avoids a dependency plus a
second migration history to reason about. What it does keep from a real tool is
the part that matters in production: ordered application, one transaction per
migration, a recorded history, and checksum drift detection so an edited
migration is reported rather than silently ignored.
"""

from __future__ import annotations

import hashlib
import logging
from importlib import resources
from pathlib import Path

from psycopg import Connection
from psycopg.rows import DictRow

from du_chapters.errors import MigrationError

logger = logging.getLogger(__name__)

_BOOTSTRAP = """
CREATE SCHEMA IF NOT EXISTS etl_meta;

CREATE TABLE IF NOT EXISTS etl_meta.schema_migrations (
    version     text PRIMARY KEY,
    checksum    text        NOT NULL,
    applied_at  timestamptz NOT NULL DEFAULT now(),
    duration_ms integer     NOT NULL DEFAULT 0
);
"""


def migrations_dir() -> Path:
    """Locate the packaged ``migrations`` directory."""
    return Path(str(resources.files("du_chapters") / "migrations"))


def discover(directory: Path | None = None) -> list[Path]:
    """Return migration files in lexical (therefore numeric) order."""
    target = directory or migrations_dir()
    if not target.is_dir():
        raise MigrationError(f"migrations directory not found: {target}")
    return sorted(target.glob("*.sql"))


def _checksum(sql_text: str) -> str:
    return hashlib.sha256(sql_text.encode("utf-8")).hexdigest()


def apply_migrations(
    conn: Connection[DictRow],
    *,
    directory: Path | None = None,
) -> list[str]:
    """Apply any pending migrations and return the versions that were applied.

    Raises :class:`MigrationError` if a previously applied migration's contents
    have changed, which almost always means someone edited history instead of
    adding a new file.
    """
    # psycopg opens an implicit transaction on the first statement of a
    # non-autocommit connection, which would turn each `conn.transaction()`
    # below into a *savepoint* of one long-lived transaction - so nothing would
    # actually commit until the very end. Switching to autocommit makes each
    # `transaction()` block a genuine BEGIN/COMMIT, which is what "one
    # transaction per migration" has to mean.
    restore_autocommit = conn.autocommit
    if not conn.autocommit:
        conn.commit()
        conn.set_autocommit(True)

    try:
        return _apply(conn, directory)
    finally:
        if not restore_autocommit:
            conn.set_autocommit(False)


def _apply(conn: Connection[DictRow], directory: Path | None) -> list[str]:
    with conn.transaction():
        conn.execute(_BOOTSTRAP)

    applied_rows = conn.execute(
        "SELECT version, checksum FROM etl_meta.schema_migrations"
    ).fetchall()
    already_applied = {row["version"]: row["checksum"] for row in applied_rows}

    newly_applied: list[str] = []

    for path in discover(directory):
        version = path.stem
        sql_text = path.read_text(encoding="utf-8")
        checksum = _checksum(sql_text)

        if version in already_applied:
            if already_applied[version] != checksum:
                raise MigrationError(
                    f"migration {version} has changed since it was applied. "
                    "Add a new migration instead of editing an applied one."
                )
            continue

        logger.info("applying migration %s", version)
        with conn.transaction():
            start = conn.execute("SELECT clock_timestamp() AS t").fetchone()
            conn.execute(sql_text)
            end = conn.execute("SELECT clock_timestamp() AS t").fetchone()
            duration_ms = 0
            if start and end:
                duration_ms = int((end["t"] - start["t"]).total_seconds() * 1000)
            conn.execute(
                """
                INSERT INTO etl_meta.schema_migrations (version, checksum, duration_ms)
                VALUES (%s, %s, %s)
                """,
                (version, checksum, duration_ms),
            )
        newly_applied.append(version)
        logger.info("applied migration %s in %sms", version, duration_ms)

    if not newly_applied:
        logger.info("migrations up to date (%s applied)", len(already_applied))

    return newly_applied
