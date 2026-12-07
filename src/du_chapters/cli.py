"""Command line interface.

Exit codes are chosen for schedulers: ``0`` do not retry (including a run skipped
because another was already in flight), ``1`` failed and retrying is worthwhile,
``2`` the configuration is wrong and retrying will not help.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from collections.abc import Callable
from contextlib import AbstractContextManager
from dataclasses import asdict, replace
from datetime import UTC, datetime, timedelta

import psycopg
from psycopg import Connection
from psycopg.rows import DictRow

from du_chapters.backfill import Backfiller, BackfillRequest
from du_chapters.config import Settings, get_settings
from du_chapters.db.connection import connect
from du_chapters.db.migrations import apply_migrations
from du_chapters.db.repositories import RunRepository
from du_chapters.errors import ConfigurationError, DUChaptersError
from du_chapters.extract import ArcGISClient
from du_chapters.models import RunMode, RunRequest, RunStatus
from du_chapters.pipeline import Pipeline, run_with_retry

logger = logging.getLogger(__name__)

EXIT_OK, EXIT_FAILURE, EXIT_USAGE = 0, 1, 2


def parse_timestamp(value: str) -> datetime:
    """Parse an ISO 8601 date or datetime, defaulting to UTC."""
    try:
        parsed = datetime.fromisoformat(value.strip())
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"expected ISO 8601 (e.g. 2026-01-31 or 2026-01-31T14:00:00Z), got {value!r}"
        ) from exc
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed


def build_parser() -> argparse.ArgumentParser:
    """Construct the argument parser."""
    parser = argparse.ArgumentParser(
        prog="du-etl", description="ETL for Ducks Unlimited university chapters."
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("migrate", help="Apply pending database migrations.")
    sub.add_parser("healthcheck", help="Verify the database and source API are reachable.")

    run = sub.add_parser("run", help="Run once, resuming from the last successful run.")
    run.add_argument(
        "--mode",
        choices=[RunMode.INCREMENTAL.value, RunMode.FULL.value],
        help="Force a mode. Default: decided from the anchor.",
    )
    run.add_argument("--trigger", default="manual", help="Provenance recorded in run_history.")
    run.add_argument("--dry-run", action="store_true", help="Do the work, then roll back.")
    run.add_argument("--migrate", action="store_true", help="Apply pending migrations first.")
    run.add_argument(
        "--retries",
        type=int,
        help="Attempts at the whole run on a transient failure. Default: DU_RETRY_ATTEMPTS.",
    )
    run.add_argument(
        "--retry-delay",
        type=float,
        help="Seconds before the first retry, doubling thereafter. Default: DU_RETRY_DELAY_SECONDS.",
    )

    back = sub.add_parser("backfill", help="Replay a custom period window by window.")
    back.add_argument("--start", type=parse_timestamp, required=True)
    back.add_argument("--end", type=parse_timestamp, required=True)
    back.add_argument("--window-hours", type=float, help="Default: the schedule interval.")
    back.add_argument("--all-windows", action="store_true", help="Replay covered windows too.")
    back.add_argument("--advance-watermark", action="store_true", help="Let the anchor move.")
    back.add_argument(
        "--continue-on-error", action="store_true", help="Report failures at the end."
    )
    back.add_argument("--dry-run", action="store_true")
    back.add_argument("--plan-only", action="store_true", help="Print the windows, then exit.")

    status = sub.add_parser("status", help="Show the anchor, freshness and recent runs.")
    status.add_argument("--limit", type=int, default=10)
    status.add_argument("--json", action="store_true", dest="as_json")

    return parser


def _require_dsn(settings: Settings) -> None:
    """A missing connection string is a usage error, not a retryable failure."""
    if not settings.database.dsn:
        raise ConfigurationError(
            "DU_DATABASE_URL is not set. Example: postgresql://du_etl:password@localhost:5432/du"
        )


def _db(
    settings: Settings, *, autocommit: bool = False
) -> AbstractContextManager[Connection[DictRow]]:
    """Open a connection with the configured timeouts."""
    _require_dsn(settings)
    return connect(settings.database, autocommit=autocommit)


def cmd_migrate(settings: Settings, _args: argparse.Namespace | None = None) -> int:
    with _db(settings) as conn:
        applied = apply_migrations(conn)
    print(f"Applied {len(applied)} migration(s): {', '.join(applied) or 'none pending'}")
    return EXIT_OK


def cmd_run(settings: Settings, args: argparse.Namespace) -> int:
    if args.migrate:
        cmd_migrate(settings)

    policy = replace(
        settings.retry,
        **{
            key: value
            for key, value in (
                ("attempts", args.retries),
                ("delay_seconds", args.retry_delay),
            )
            if value is not None
        },
    )

    with ArcGISClient(settings.source) as client:
        result = run_with_retry(
            Pipeline(settings, client),
            RunRequest(
                mode=RunMode(args.mode) if args.mode else None,
                trigger=args.trigger,
                dry_run=args.dry_run,
            ),
            policy,
        )

    print(json.dumps(asdict(result), indent=2, default=str))
    # A skip is healthy: another run is already doing the work.
    return EXIT_OK if result.status in (RunStatus.SUCCESS, RunStatus.SKIPPED) else EXIT_FAILURE


def cmd_backfill(settings: Settings, args: argparse.Namespace) -> int:
    request = BackfillRequest(
        start=args.start,
        end=args.end,
        step=timedelta(hours=args.window_hours) if args.window_hours else None,
        only_missing=not args.all_windows,
        advance_watermark=args.advance_watermark,
        dry_run=args.dry_run,
        continue_on_error=args.continue_on_error,
    )
    with ArcGISClient(settings.source) as client:
        backfiller = Backfiller(settings, Pipeline(settings, client))

        if args.plan_only:
            planned, covered = backfiller.plan(request)
            print(f"{len(planned)} window(s) to replay, {covered} already covered:")
            print("\n".join(f"  {w}" for w in planned))
            return EXIT_OK

        report = backfiller.execute(request)

    print(
        json.dumps(
            {
                "period": str(report.requested),
                "windows_planned": len(report.planned),
                "windows_run": len(report.results),
                "windows_already_covered": report.skipped_already_covered,
                "rows_inserted": report.rows_inserted,
                "rows_updated": report.rows_updated,
                "failures": [{"window": str(w), "error": e} for w, e in report.failures],
            },
            indent=2,
        )
    )
    return EXIT_OK if report.succeeded else EXIT_FAILURE


def cmd_status(settings: Settings, args: argparse.Namespace) -> int:
    with _db(settings, autocommit=True) as conn:
        runs = RunRepository(conn, settings.pipeline_name)
        health = runs.health()
        recent = runs.recent(limit=args.limit)

    if args.as_json:
        print(json.dumps({"health": health, "recent_runs": recent}, indent=2, default=str))
        return EXIT_OK

    if not health:
        print(f"No state recorded yet for pipeline {settings.pipeline_name!r}.")
        return EXIT_OK

    hours = health["hours_since_success"]
    for label, value in (
        ("Pipeline", health["pipeline_name"]),
        ("Last success", health["last_success_at"]),
        ("Hours since success", f"{float(hours):.2f}" if hours is not None else "n/a"),
        ("Last reconcile", health["last_full_reconcile_at"]),
        ("OBJECTID anchor", health["last_object_id"]),
        ("Active chapters", health["active_chapter_count"]),
        ("Failures (24h)", health["failures_last_24h"]),
    ):
        print(f"{label:<20}: {value}")

    print(f"\n{'started':26} {'mode':12} {'status':8} {'ins':>5} {'upd':>5} {'del':>5}")
    for r in recent:
        print(
            f"{str(r['started_at'])[:26]:26} {r['run_mode']:12} {r['status']:8} "
            f"{r['rows_inserted']:>5} {r['rows_updated']:>5} {r['rows_soft_deleted']:>5}"
        )
    return EXIT_OK


def cmd_healthcheck(settings: Settings, _args: argparse.Namespace | None = None) -> int:
    """Check both dependencies and report which one is unhappy."""
    problems: list[str] = []

    try:
        with _db(settings, autocommit=True) as conn:
            conn.execute("SELECT 1")
        print("database: OK")
    except Exception as exc:  # noqa: BLE001 - health checks report, never raise
        problems.append(f"database: {exc}")

    try:
        # One attempt: a health check should report, not sit through retries.
        with ArcGISClient(replace(settings.source, max_attempts=1)) as client:
            print(f"source: OK ({client.count(settings.state_codes)} rows)")
    except Exception as exc:  # noqa: BLE001
        problems.append(f"source: {exc}")

    for problem in problems:
        print(f"UNHEALTHY {problem}", file=sys.stderr)
    return EXIT_FAILURE if problems else EXIT_OK


COMMANDS: dict[str, Callable[[Settings, argparse.Namespace], int]] = {
    "migrate": cmd_migrate,
    "run": cmd_run,
    "backfill": cmd_backfill,
    "status": cmd_status,
    "healthcheck": cmd_healthcheck,
}


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint."""
    args = build_parser().parse_args(argv)

    try:
        settings = get_settings()
    except Exception as exc:  # noqa: BLE001 - configuration errors must be legible
        print(f"Invalid configuration: {exc}", file=sys.stderr)
        return EXIT_USAGE

    logging.basicConfig(
        level=settings.log_level.upper(),
        format="%(asctime)s %(levelname)-8s %(name)s %(message)s",
        stream=sys.stdout,
    )
    # httpx logs every request line at INFO, including the full query URL.
    logging.getLogger("httpx").setLevel(logging.WARNING)

    try:
        if args.command != "healthcheck":
            _require_dsn(settings)
        return COMMANDS[args.command](settings, args)
    except ConfigurationError as exc:
        print(f"Configuration error: {exc}", file=sys.stderr)
        return EXIT_USAGE
    except DUChaptersError as exc:
        logger.error("%s failed: %s", args.command, exc)
        return EXIT_FAILURE
    except psycopg.OperationalError as exc:
        # An unreachable database is an operational condition, not a crash. The
        # connection was already retried; a stack trace here helps nobody.
        print(f"Cannot reach the database: {exc}".strip(), file=sys.stderr)
        print(
            "Check DU_DATABASE_URL and that PostgreSQL is running.",
            file=sys.stderr,
        )
        return EXIT_FAILURE
    except KeyboardInterrupt:  # pragma: no cover
        print("Interrupted.", file=sys.stderr)
        return EXIT_FAILURE
    except Exception as exc:
        logger.error("%s failed unexpectedly: %s", args.command, exc, exc_info=True)
        return EXIT_FAILURE
