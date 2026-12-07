"""Tests for argument parsing, command dispatch and exit codes."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import uuid4

import psycopg
import pytest

from du_chapters import cli
from du_chapters.config import Settings
from du_chapters.models import RunMode, RunRequest, RunResult, RunStatus, RunWindow
from du_chapters.pipeline import Pipeline

NOW = datetime(2026, 9, 11, 12, 0, tzinfo=UTC)


class _FakeClient:
    """Stands in for the HTTP client the CLI opens as a context manager."""

    def __init__(self, *_args: object, **_kwargs: object) -> None: ...

    def __enter__(self) -> _FakeClient:
        return self

    def __exit__(self, *_exc: object) -> None: ...

    def count(self, states: object) -> int:
        return 0


@pytest.fixture(autouse=True)
def _no_http(monkeypatch: pytest.MonkeyPatch) -> None:
    """No CLI test should open a socket."""
    monkeypatch.setattr(cli, "ArcGISClient", _FakeClient)


@pytest.fixture(autouse=True)
def _settings(monkeypatch: pytest.MonkeyPatch) -> Settings:
    """Give every test a valid configuration without touching the environment."""
    settings = Settings(
        database_url="postgresql://user:pw@localhost:5432/du",
        states="CA",
        log_level="WARNING",
    )
    monkeypatch.setattr(cli, "get_settings", lambda: settings)
    return settings


def result(status: RunStatus = RunStatus.SUCCESS) -> RunResult:
    return RunResult(
        run_id=uuid4(),
        mode=RunMode.INCREMENTAL,
        status=status,
        window=RunWindow(NOW - timedelta(hours=1), NOW),
        rows_extracted=1,
        rows_staged=1,
        rows_inserted=1,
    )


class TestParseTimestamp:
    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            ("2026-01-31", datetime(2026, 1, 31, tzinfo=UTC)),
            ("2026-01-31T14:00:00", datetime(2026, 1, 31, 14, tzinfo=UTC)),
            ("2026-01-31T14:00:00+00:00", datetime(2026, 1, 31, 14, tzinfo=UTC)),
        ],
    )
    def test_accepts_iso_forms_and_defaults_to_utc(self, value, expected) -> None:
        assert cli.parse_timestamp(value) == expected

    def test_preserves_an_explicit_offset(self) -> None:
        parsed = cli.parse_timestamp("2026-01-31T14:00:00+02:00")
        assert parsed.utcoffset() == timedelta(hours=2)

    @pytest.mark.parametrize("value", ["yesterday", "31/01/2026", ""])
    def test_rejects_unparseable_input_with_a_useful_message(self, value) -> None:
        with pytest.raises(Exception, match="ISO 8601"):
            cli.parse_timestamp(value)


class TestParser:
    def test_a_command_is_required(self) -> None:
        with pytest.raises(SystemExit):
            cli.build_parser().parse_args([])

    def test_run_defaults_to_automatic_mode(self) -> None:
        args = cli.build_parser().parse_args(["run"])
        assert args.mode is None
        assert args.dry_run is False
        assert args.trigger == "manual"

    def test_backfill_mode_cannot_be_forced_on_run(self) -> None:
        """`backfill` is its own command; --mode backfill would be meaningless."""
        with pytest.raises(SystemExit):
            cli.build_parser().parse_args(["run", "--mode", "backfill"])

    def test_backfill_requires_a_period(self) -> None:
        with pytest.raises(SystemExit):
            cli.build_parser().parse_args(["backfill", "--start", "2026-01-01"])

    def test_backfill_parses_its_flags(self) -> None:
        args = cli.build_parser().parse_args(
            [
                "backfill",
                "--start",
                "2026-01-01",
                "--end",
                "2026-01-02",
                "--window-hours",
                "6",
                "--all-windows",
                "--advance-watermark",
            ]
        )
        assert args.start == datetime(2026, 1, 1, tzinfo=UTC)
        assert args.window_hours == 6
        assert args.all_windows is True
        assert args.advance_watermark is True


class TestRunCommand:
    def test_success_exits_zero(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(Pipeline, "run", lambda self, request=None: result())
        assert cli.main(["run"]) == cli.EXIT_OK

    def test_a_skipped_run_is_not_a_failure(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Another run holds the lock; retrying would achieve nothing."""
        monkeypatch.setattr(Pipeline, "run", lambda self, request=None: result(RunStatus.SKIPPED))
        assert cli.main(["run"]) == cli.EXIT_OK

    def test_an_unexpected_error_exits_one_so_the_scheduler_retries(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def explode(self, request=None):
            raise RuntimeError("upstream down")

        monkeypatch.setattr(Pipeline, "run", explode)
        assert cli.main(["run"]) == cli.EXIT_FAILURE

    def test_the_forced_mode_is_passed_through(self, monkeypatch: pytest.MonkeyPatch) -> None:
        seen: dict = {}

        def capture(self, request=None):
            seen["request"] = request
            return result()

        monkeypatch.setattr(Pipeline, "run", capture)
        cli.main(["run", "--mode", "full", "--trigger", "scheduler"])

        assert seen["request"].mode is RunMode.FULL
        assert seen["request"].trigger == "scheduler"


class TestDatabaseUnreachable:
    def test_reports_concisely_without_a_traceback(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
    ) -> None:
        """Forgetting to start PostgreSQL is an operational condition, not a crash."""

        def refuse(self: Pipeline, request: RunRequest | None = None) -> RunResult:
            raise psycopg.OperationalError("connection refused")

        monkeypatch.setattr(Pipeline, "run", refuse)
        assert cli.main(["run"]) == cli.EXIT_FAILURE

        err = capsys.readouterr().err
        assert "Cannot reach the database" in err
        assert "DU_DATABASE_URL" in err
        assert "Traceback" not in err


class TestConfigurationErrors:
    def test_a_missing_database_url_is_a_usage_error(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Exit 2, not 1: retrying will not conjure a connection string."""
        monkeypatch.setattr(
            cli, "get_settings", lambda: Settings(database_url="", log_level="WARNING")
        )
        assert cli.main(["run"]) == cli.EXIT_USAGE

    def test_invalid_settings_are_reported_legibly(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
    ) -> None:
        def explode():
            raise ValueError("states must be two-letter alphabetic codes")

        monkeypatch.setattr(cli, "get_settings", explode)
        assert cli.main(["run"]) == cli.EXIT_USAGE
        assert "Invalid configuration" in capsys.readouterr().err
