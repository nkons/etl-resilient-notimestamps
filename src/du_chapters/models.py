"""Domain types shared by the extract, transform, load and control layers.

Plain frozen dataclasses rather than ORM entities: the pipeline is SQL-first, so
keeping these independent of the schema lets the transform layer be tested
without a connection.
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any, Protocol, runtime_checkable
from uuid import UUID


class RunMode(StrEnum):
    """How a run selects rows.

    ``INCREMENTAL`` takes only rows above the OBJECTID anchor; ``FULL`` re-reads
    the whole in-scope snapshot and is the only mode that detects updates and
    deletes; ``BACKFILL`` is an operator-driven replay of historical windows.
    """

    INCREMENTAL = "incremental"
    FULL = "full"
    BACKFILL = "backfill"

    @property
    def is_full_scan(self) -> bool:
        """Whether the run re-reads the whole in-scope snapshot.

        Backfills scan fully like a reconcile, but must never soft-delete: a
        historical window has no authority over what is live today.
        """
        return self in (RunMode.FULL, RunMode.BACKFILL)


class RunStatus(StrEnum):
    """Terminal (or in-flight) state of a run."""

    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    SKIPPED = "skipped"


@dataclass(frozen=True, slots=True)
class RunWindow:
    """Half-open ingestion-time window ``[start, end)``."""

    start: datetime
    end: datetime

    def __post_init__(self) -> None:
        if self.end < self.start:
            raise ValueError("window end must not precede window start")

    @property
    def duration_hours(self) -> float:
        return (self.end - self.start).total_seconds() / 3600.0

    def __str__(self) -> str:
        return f"[{self.start.isoformat()} -> {self.end.isoformat()})"


@dataclass(frozen=True, slots=True)
class RunRequest:
    """What the caller wants from one run.

    Grouping these means :meth:`Pipeline.run`, the backfiller and the CLI all
    pass one value instead of five positional flags.
    """

    mode: RunMode | None = None
    trigger: str = "manual"
    window: RunWindow | None = None
    advance_watermark: bool = True
    dry_run: bool = False


@dataclass(frozen=True, slots=True)
class RunPlan:
    """The decision about what a run covers, and why."""

    mode: RunMode
    reason: str
    window: RunWindow


@dataclass(frozen=True, slots=True)
class SourceFeature:
    """One feature from the source, mapped onto domain names but not validated.

    Values are deliberately untyped: they are whatever the source sent, and
    deciding whether that is acceptable is the transformer's job. ``raw`` keeps
    the original payload for audit and for quarantining rejected rows.
    """

    object_id: int
    chapter_id: object
    chapter_name: object
    city: object
    state: object
    longitude: float | None
    latitude: float | None
    raw: dict[str, Any]


# ~1cm at the equator. Rounding before hashing stops floating point noise from
# presenting as a change on every run.
COORDINATE_PRECISION = 7

# Unit separator: cannot occur in the source's free-text fields, so it is a safe
# delimiter for the hash pre-image.
_HASH_SEPARATOR = "\x1f"


@runtime_checkable
class SourceClient(Protocol):
    """What the pipeline needs from a source of chapters.

    Declaring this lets the pipeline depend on a contract instead of the
    concrete ArcGIS client, and makes the test double verifiable: a change to
    the real client's signature now fails type-checking of the fake.
    """

    def count(self, states: Sequence[str]) -> int:
        """Number of features in scope."""
        ...

    def iter_features(
        self, states: Sequence[str], *, min_object_id: int = 0
    ) -> Iterator[SourceFeature]:
        """Every in-scope feature with ``OBJECTID`` above ``min_object_id``."""
        ...


@dataclass(frozen=True, slots=True)
class ChapterRecord:
    """A validated chapter, ready to be staged."""

    object_id: int
    chapter_id: str
    chapter_name: str
    city: str | None
    state: str
    longitude: float
    latitude: float
    source_payload: dict[str, Any]
    extracted_at: datetime

    @property
    def row_hash(self) -> str:
        """Stable SHA-256 over the business columns.

        Derived rather than stored: the upsert uses it to skip no-op writes, and
        a hash that can be passed in is a hash that can be passed in wrong.
        """
        parts = (
            self.chapter_id,
            self.chapter_name,
            self.city or "",
            self.state,
            f"{self.longitude:.{COORDINATE_PRECISION}f}",
            f"{self.latitude:.{COORDINATE_PRECISION}f}",
        )
        return hashlib.sha256(_HASH_SEPARATOR.join(parts).encode("utf-8")).hexdigest()


@dataclass(frozen=True, slots=True)
class RejectedRecord:
    """A source row that failed validation and was quarantined."""

    object_id: int | None
    reason: str
    payload: dict[str, Any]


@dataclass(frozen=True, slots=True)
class TransformResult:
    """Outcome of validating a batch of source features."""

    records: list[ChapterRecord]
    rejected: list[RejectedRecord]

    @property
    def total(self) -> int:
        return len(self.records) + len(self.rejected)

    @property
    def reject_ratio(self) -> float:
        return len(self.rejected) / self.total if self.total else 0.0


@dataclass(frozen=True, slots=True)
class PipelineState:
    """The resume anchor stored in ``etl_meta.pipeline_state``."""

    pipeline_name: str
    last_success_at: datetime | None = None
    last_object_id: int = 0
    last_full_reconcile_at: datetime | None = None
    last_run_id: UUID | None = None


@dataclass(frozen=True, slots=True)
class RunResult:
    """Everything worth reporting about a run."""

    run_id: UUID
    mode: RunMode
    status: RunStatus
    window: RunWindow
    rows_extracted: int = 0
    rows_rejected: int = 0
    rows_staged: int = 0
    rows_inserted: int = 0
    rows_updated: int = 0
    rows_soft_deleted: int = 0
    source_max_object_id: int | None = None
    duration_ms: int = 0
    error_type: str | None = None
    error_message: str | None = None

    @property
    def succeeded(self) -> bool:
        return self.status is RunStatus.SUCCESS
