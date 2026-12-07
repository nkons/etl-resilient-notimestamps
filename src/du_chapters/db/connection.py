"""Connection management.

The pipeline deliberately uses **two** connections per run:

* a *control* connection in autocommit mode, which records run history even when
  the data transaction rolls back; and
* a *data* connection, where staging, upsert and the watermark advance all commit
  as a single atomic unit.

That split is what makes "resume from the last successful run" safe: the anchor
can only move if the data it describes is committed.
"""

from __future__ import annotations

import hashlib
import logging
from collections.abc import Iterator
from contextlib import contextmanager

import psycopg
from psycopg import Connection
from psycopg.rows import DictRow, dict_row
from psycopg.sql import SQL, Literal
from tenacity import (
    RetryCallState,
    Retrying,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential_jitter,
)

from du_chapters.config import DatabaseConfig
from du_chapters.errors import is_retryable

logger = logging.getLogger(__name__)


@contextmanager
def connect(config: DatabaseConfig, *, autocommit: bool = False) -> Iterator[Connection[DictRow]]:
    """Open a connection with sane timeouts, closing it on exit.

    ``statement_timeout`` is set server-side so a pathological query cannot hang a
    scheduled job until the platform kills it.
    """
    conn = _connect_with_retry(config, autocommit)
    try:
        conn.execute(SQL("SET statement_timeout = {}").format(Literal(config.statement_timeout_ms)))
        if not autocommit:
            conn.commit()
        yield conn
    finally:
        conn.close()


def _connect_with_retry(config: DatabaseConfig, autocommit: bool) -> Connection[DictRow]:
    """Open a connection, retrying while the failure still looks transient.

    Cloud SQL restarts for maintenance and fails over between zones; both
    present as an OperationalError for a few seconds. Without this the run simply
    fails and waits until tomorrow, which is a poor response to a database that is
    back before the first backoff elapses.
    """
    retryer: Retrying = Retrying(
        retry=retry_if_exception(is_retryable),
        wait=wait_exponential_jitter(
            multiplier=config.retry.delay_seconds, max=config.retry.max_delay_seconds
        ),
        stop=stop_after_attempt(config.retry.attempts),
        before_sleep=_log_retry,
        reraise=True,
    )
    return retryer(
        lambda: psycopg.connect(
            config.dsn,
            autocommit=autocommit,
            row_factory=dict_row,
            connect_timeout=config.connect_timeout_seconds,
        )
    )


def _log_retry(state: RetryCallState) -> None:
    exc = state.outcome.exception() if state.outcome else None
    logger.warning(
        "database connection attempt %s failed, retrying in %.1fs: %s",
        state.attempt_number,
        state.idle_for,
        exc,
    )


def advisory_lock_key(name: str) -> int:
    """Derive a stable signed 64-bit advisory lock key from ``name``.

    BLAKE2b rather than :func:`hash`, which is randomised per process.
    """
    digest = hashlib.blake2b(name.encode("utf-8"), digest_size=8).digest()
    return int.from_bytes(digest, byteorder="big", signed=True)


@contextmanager
def try_advisory_lock(conn: Connection[DictRow], name: str) -> Iterator[bool]:
    """Try to take a session-level advisory lock, releasing it on exit.

    Yields ``True`` if acquired, so a slow run still going when the scheduler
    fires again exits cleanly instead of racing through the same staging table.
    """
    key = advisory_lock_key(name)
    row = conn.execute("SELECT pg_try_advisory_lock(%s) AS acquired", (key,)).fetchone()
    acquired = bool(row and row["acquired"])

    if not acquired:
        logger.warning("advisory lock %s (key %s) is held elsewhere", name, key)
        yield False
        return

    try:
        yield True
    finally:
        conn.execute("SELECT pg_advisory_unlock(%s)", (key,))
