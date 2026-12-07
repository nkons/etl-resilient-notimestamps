"""Configuration, loaded from environment variables (prefix ``DU_``).

``Settings`` is the env-parsing layer. Each component takes the small frozen
slice it needs - :class:`SourceConfig`, :class:`DatabaseConfig`,
:class:`SchedulePolicy`, :class:`QualityGates` - rather than the whole object, so
nothing depends on settings it does not use and the slices can be built directly
in tests.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from functools import lru_cache

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

# The ArcGIS feature service behind https://gis.ducks.org/datasets/du-university-chapters
DEFAULT_SERVICE_URL = (
    "https://services2.arcgis.com/5I7u4SJE1vUr79JC/ArcGIS/rest/services"
    "/UniversityChapters_Public/FeatureServer"
)
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


@dataclass(frozen=True, slots=True)
class SourceConfig:
    """Everything the ArcGIS client needs."""

    layer_url: str
    page_size: int = 1000
    max_pages: int = 500
    timeout_seconds: float = 30.0
    connect_timeout_seconds: float = 10.0
    max_attempts: int = 5
    backoff_initial_seconds: float = 1.0
    backoff_max_seconds: float = 30.0
    user_agent: str = "du-chapters-etl/1.0"


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    """Exponential backoff for an operation that may be attempted again."""

    attempts: int = 3
    delay_seconds: float = 5.0
    max_delay_seconds: float = 60.0

    def delay_for(self, attempt: int) -> float:
        """Seconds to wait after the given (1-based) failed attempt."""
        return float(min(self.delay_seconds * 2 ** (attempt - 1), self.max_delay_seconds))


@dataclass(frozen=True, slots=True)
class DatabaseConfig:
    """Connection string, session timeouts, and how hard to retry connecting."""

    dsn: str
    connect_timeout_seconds: int = 10
    statement_timeout_ms: int = 120_000
    retry: RetryPolicy = field(
        # Shorter than the run-level policy: a database that is coming back from
        # a failover usually does so within seconds.
        default_factory=lambda: RetryPolicy(attempts=3, delay_seconds=2.0, max_delay_seconds=10.0)
    )


@dataclass(frozen=True, slots=True)
class SchedulePolicy:
    """The rules that decide what a run covers and how it reads the source."""

    # Daily. The pipeline is scheduled for 03:00 UTC.
    interval_minutes: int = 1440
    initial_load_start: datetime = EPOCH

    # The source has no edit timestamp, so updates and deletes are only
    # detectable by comparing a full snapshot this often.
    #
    # Deliberately *below* the 24-hour cadence, which has two consequences worth
    # knowing. Every scheduled run reconciles, so edits and deletions are picked
    # up the same day rather than up to a cycle late - at 177 rows a reconcile
    # costs one extra page, so there is nothing to save by skipping it. And the
    # mode stays stable: at exactly 24 it would flip between full and incremental
    # on a few seconds of run-to-run jitter.
    reconcile_interval_hours: int = 20

    # An anchor older than this means an unknown amount of missed change, so
    # reconcile rather than trusting the OBJECTID cursor. Unreachable while
    # reconcile_interval_hours is below the schedule, since every run already
    # reconciles; it matters if that interval is raised for a larger dataset.
    catchup_threshold_hours: int = 48

    @property
    def interval(self) -> timedelta:
        return timedelta(minutes=self.interval_minutes)


@dataclass(frozen=True, slots=True)
class QualityGates:
    """Thresholds that decide whether a batch may be published."""

    max_reject_ratio: float = 0.05

    # A reconcile returning fewer rows than this is treated as an upstream
    # outage, so soft deletes cannot wipe live data.
    min_reconcile_rows: int = 1


class Settings(BaseSettings):
    """Runtime settings, validated at startup.

    ``.env.example`` documents every value.
    """

    model_config = SettingsConfigDict(
        env_prefix="DU_", env_file=".env", env_file_encoding="utf-8", extra="ignore", frozen=True
    )

    environment: str = "local"
    log_level: str = "INFO"

    # -- Source --------------------------------------------------------------
    arcgis_service_url: str = DEFAULT_SERVICE_URL
    arcgis_layer_id: int = Field(default=0, ge=0)

    # Comma separated. A string rather than list[str] because pydantic-settings
    # would otherwise demand JSON syntax in the environment variable.
    states: str = "CA"

    page_size: int = Field(default=1000, ge=1, le=2000)
    max_pages: int = Field(default=500, ge=1)
    http_timeout_seconds: float = Field(default=30.0, gt=0)
    http_connect_timeout_seconds: float = Field(default=10.0, gt=0)
    http_max_attempts: int = Field(default=5, ge=1, le=10)
    http_backoff_initial_seconds: float = Field(default=1.0, gt=0)
    http_backoff_max_seconds: float = Field(default=30.0, gt=0)
    user_agent: str = "du-chapters-etl/1.0"

    # -- Database ------------------------------------------------------------
    database_url: SecretStr = SecretStr("")
    db_connect_timeout_seconds: int = Field(default=10, ge=1)
    db_statement_timeout_ms: int = Field(default=120_000, ge=1000)
    db_retry_attempts: int = Field(default=3, ge=1, le=10)
    db_retry_delay_seconds: float = Field(default=2.0, gt=0)

    # -- Pipeline ------------------------------------------------------------
    pipeline_name: str = "du_university_chapters"
    schedule_interval_minutes: int = Field(default=1440, ge=1)
    initial_load_start: datetime = EPOCH
    reconcile_interval_hours: int = Field(default=20, ge=1)
    catchup_threshold_hours: int = Field(default=48, ge=1)
    staging_retention_days: int = Field(default=7, ge=0)

    # Whole-run retry, inside the container. Covers a transient failure that
    # survived the per-request retries without waiting a whole day for the
    # next scheduled run.
    retry_attempts: int = Field(default=3, ge=1, le=10)
    retry_delay_seconds: float = Field(default=5.0, gt=0)
    retry_max_delay_seconds: float = Field(default=60.0, gt=0)

    # -- Data quality gates --------------------------------------------------
    max_reject_ratio: float = Field(default=0.05, ge=0.0, le=1.0)
    min_reconcile_rows: int = Field(default=1, ge=0)

    @field_validator("states")
    @classmethod
    def _check_states(cls, value: str) -> str:
        codes = [part.strip().upper() for part in value.split(",") if part.strip()]
        if not codes:
            raise ValueError("states must contain at least one state code")
        # Strict: these values are interpolated into the source WHERE clause.
        if any(len(code) != 2 or not code.isalpha() for code in codes):
            raise ValueError("states must be two-letter alphabetic codes, e.g. 'CA,OR,WA'")
        return ",".join(codes)

    @field_validator("initial_load_start")
    @classmethod
    def _require_tz(cls, value: datetime) -> datetime:
        return value.replace(tzinfo=UTC) if value.tzinfo is None else value

    @property
    def state_codes(self) -> tuple[str, ...]:
        """States to ingest, as a normalised tuple."""
        return tuple(self.states.split(","))

    @property
    def source(self) -> SourceConfig:
        return SourceConfig(
            layer_url=f"{self.arcgis_service_url.rstrip('/')}/{self.arcgis_layer_id}",
            page_size=self.page_size,
            max_pages=self.max_pages,
            timeout_seconds=self.http_timeout_seconds,
            connect_timeout_seconds=self.http_connect_timeout_seconds,
            max_attempts=self.http_max_attempts,
            backoff_initial_seconds=self.http_backoff_initial_seconds,
            backoff_max_seconds=self.http_backoff_max_seconds,
            user_agent=self.user_agent,
        )

    @property
    def database(self) -> DatabaseConfig:
        return DatabaseConfig(
            dsn=self.database_url.get_secret_value(),
            connect_timeout_seconds=self.db_connect_timeout_seconds,
            statement_timeout_ms=self.db_statement_timeout_ms,
            retry=RetryPolicy(
                attempts=self.db_retry_attempts,
                delay_seconds=self.db_retry_delay_seconds,
                max_delay_seconds=self.db_retry_delay_seconds * 5,
            ),
        )

    @property
    def schedule(self) -> SchedulePolicy:
        return SchedulePolicy(
            interval_minutes=self.schedule_interval_minutes,
            initial_load_start=self.initial_load_start,
            reconcile_interval_hours=self.reconcile_interval_hours,
            catchup_threshold_hours=self.catchup_threshold_hours,
        )

    @property
    def retry(self) -> RetryPolicy:
        return RetryPolicy(
            attempts=self.retry_attempts,
            delay_seconds=self.retry_delay_seconds,
            max_delay_seconds=self.retry_max_delay_seconds,
        )

    @property
    def gates(self) -> QualityGates:
        return QualityGates(
            max_reject_ratio=self.max_reject_ratio,
            min_reconcile_rows=self.min_reconcile_rows,
        )


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return the process-wide settings instance."""
    return Settings()
