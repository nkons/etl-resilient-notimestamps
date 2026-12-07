"""Unit tests for the retry predicate, the backoff policy and whole-run retry."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import uuid4

import httpx
import psycopg
import pytest

from du_chapters.config import RetryPolicy, Settings
from du_chapters.errors import (
    ConfigurationError,
    DataQualityError,
    MigrationError,
    PermanentSourceError,
    RetryableSourceError,
    is_retryable,
)
from du_chapters.models import RunMode, RunRequest, RunResult, RunStatus, RunWindow
from du_chapters.pipeline import Pipeline, run_with_retry
from tests.conftest import StubSourceClient

NOW = datetime(2026, 9, 11, 12, 0, tzinfo=UTC)


def a_result(status: RunStatus = RunStatus.SUCCESS) -> RunResult:
    return RunResult(
        run_id=uuid4(),
        mode=RunMode.INCREMENTAL,
        status=status,
        window=RunWindow(NOW - timedelta(hours=1), NOW),
    )


class TestIsRetryable:
    @pytest.mark.parametrize(
        "exc",
        [
            RetryableSourceError("504 from the source"),
            psycopg.OperationalError("server closed the connection unexpectedly"),
            psycopg.errors.AdminShutdown("terminating connection"),
            psycopg.errors.SerializationFailure("could not serialize access"),
            psycopg.errors.DeadlockDetected("deadlock detected"),
            psycopg.errors.TooManyConnections("sorry, too many clients"),
            psycopg.InterfaceError("connection already closed"),
        ],
    )
    def test_transient_failures_are_worth_another_attempt(self, exc: BaseException) -> None:
        assert is_retryable(exc)

    @pytest.mark.parametrize(
        "exc",
        [
            PermanentSourceError("400 invalid field"),
            DataQualityError("too many rows failed validation"),
            ConfigurationError("DU_DATABASE_URL is not set"),
            MigrationError("migration has changed"),
            psycopg.errors.UniqueViolation("duplicate key"),
            psycopg.ProgrammingError("relation does not exist"),
            ValueError("bad input"),
        ],
    )
    def test_permanent_failures_are_not(self, exc: BaseException) -> None:
        """Retrying these only delays the alert."""
        assert not is_retryable(exc)

    def test_a_quality_gate_is_never_retried(self) -> None:
        """The batch was refused on its contents; the next attempt sees the same."""
        assert not is_retryable(DataQualityError("upstream outage"))


class TestRetryPolicy:
    def test_delay_doubles_each_attempt(self) -> None:
        policy = RetryPolicy(attempts=5, delay_seconds=5.0, max_delay_seconds=60.0)
        assert [policy.delay_for(n) for n in (1, 2, 3)] == [5.0, 10.0, 20.0]

    def test_delay_is_capped(self) -> None:
        policy = RetryPolicy(attempts=10, delay_seconds=5.0, max_delay_seconds=30.0)
        assert policy.delay_for(9) == 30.0

    def test_defaults_are_a_few_seconds(self) -> None:
        assert RetryPolicy().delay_for(1) == 5.0


class _FlakyPipeline(Pipeline):
    """Fails with the given exceptions in order, then succeeds."""

    def __init__(self, *failures: Exception) -> None:
        super().__init__(
            Settings(database_url="postgresql://unused", log_level="WARNING"),
            StubSourceClient(),
        )
        self.failures = list(failures)
        self.attempts = 0

    def run(self, request: RunRequest | None = None) -> RunResult:
        self.attempts += 1
        if self.failures:
            raise self.failures.pop(0)
        return a_result()


class _SkippingPipeline(Pipeline):
    def __init__(self) -> None:
        super().__init__(
            Settings(database_url="postgresql://unused", log_level="WARNING"),
            StubSourceClient(),
        )
        self.attempts = 0

    def run(self, request: RunRequest | None = None) -> RunResult:
        self.attempts += 1
        return a_result(RunStatus.SKIPPED)


class TestRunWithRetry:
    def setup_method(self) -> None:
        self.slept: list[float] = []
        self.policy = RetryPolicy(attempts=3, delay_seconds=5.0, max_delay_seconds=60.0)

    def _run(self, pipeline: Pipeline) -> RunResult:
        return run_with_retry(pipeline, RunRequest(), self.policy, sleep=self.slept.append)

    def test_a_clean_run_is_not_retried(self) -> None:
        pipeline = _FlakyPipeline()
        assert self._run(pipeline).succeeded
        assert pipeline.attempts == 1
        assert self.slept == []

    def test_a_transient_failure_is_retried_and_can_succeed(self) -> None:
        pipeline = _FlakyPipeline(RetryableSourceError("503"))
        assert self._run(pipeline).succeeded
        assert pipeline.attempts == 2

    def test_it_waits_a_few_seconds_between_attempts(self) -> None:
        pipeline = _FlakyPipeline(RetryableSourceError("503"), psycopg.OperationalError("failover"))
        self._run(pipeline)
        assert self.slept == [5.0, 10.0]

    def test_it_gives_up_after_the_configured_attempts(self) -> None:
        pipeline = _FlakyPipeline(*[RetryableSourceError("503")] * 5)
        with pytest.raises(RetryableSourceError):
            self._run(pipeline)
        assert pipeline.attempts == 3
        assert self.slept == [5.0, 10.0], "no sleep after the final attempt"

    def test_a_permanent_failure_fails_immediately(self) -> None:
        pipeline = _FlakyPipeline(DataQualityError("too many rejects"))
        with pytest.raises(DataQualityError):
            self._run(pipeline)
        assert pipeline.attempts == 1
        assert self.slept == []

    def test_a_database_outage_is_retried(self) -> None:
        pipeline = _FlakyPipeline(psycopg.OperationalError("server closed the connection"))
        assert self._run(pipeline).succeeded
        assert pipeline.attempts == 2

    def test_a_skipped_run_is_not_retried(self) -> None:
        """Another run holds the lock; trying again would just skip again."""
        pipeline = _SkippingPipeline()
        assert self._run(pipeline).status is RunStatus.SKIPPED
        assert pipeline.attempts == 1

    def test_a_single_attempt_policy_never_sleeps(self) -> None:
        pipeline = _FlakyPipeline(RetryableSourceError("503"))
        self.policy = RetryPolicy(attempts=1)
        with pytest.raises(RetryableSourceError):
            self._run(pipeline)
        assert pipeline.attempts == 1
        assert self.slept == []


class TestHttpRetryStillApplies:
    """The whole-run retry sits above the per-request retries, not instead."""

    def test_source_config_still_carries_its_own_backoff(self) -> None:
        source = Settings(database_url="postgresql://unused").source
        assert source.max_attempts > 1
        assert source.backoff_initial_seconds > 0

    def test_database_config_carries_a_connection_retry_policy(self) -> None:
        database = Settings(database_url="postgresql://unused").database
        assert database.retry.attempts > 1
        assert database.retry.delay_seconds > 0

    def test_the_three_layers_have_distinct_policies(self) -> None:
        settings = Settings(database_url="postgresql://unused")
        assert settings.database.retry.delay_seconds < settings.retry.delay_seconds
        assert isinstance(httpx.Timeout(settings.source.timeout_seconds), httpx.Timeout)
