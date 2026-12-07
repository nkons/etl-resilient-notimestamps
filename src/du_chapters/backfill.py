"""Backfill: replay a custom period, window by window.

Worth being explicit about what a backfill can mean here. The feature service
exposes no edit-timestamp column, so it is **not possible to ask it for "rows as
they were between two dates"** - there is no such filter and no history to query.
A backfill therefore re-reads the full in-scope snapshot for each window, records
it against that historical window (which is what closes the gap for auditing and
for ``only_missing``), upserts so re-running is idempotent, never soft-deletes
because a historical window has no authority over what is live today, and leaves
the anchor alone by default.

If the source ever gains an edit-timestamp field, only the ``RunRequest`` built
in :meth:`Backfiller._replay` needs to change.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from du_chapters.config import Settings
from du_chapters.db.connection import connect
from du_chapters.db.repositories import RunRepository
from du_chapters.errors import DUChaptersError
from du_chapters.models import RunMode, RunRequest, RunResult, RunWindow
from du_chapters.pipeline import Pipeline, run_with_retry
from du_chapters.windows import find_gaps, iter_windows

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class BackfillRequest:
    """What to replay, and how.

    ``only_missing`` makes the plan the set difference between the requested
    period and the windows a successful run already covers, so re-issuing the
    same command is safe and cheap.
    """

    start: datetime
    end: datetime
    step: timedelta | None = None
    only_missing: bool = True
    advance_watermark: bool = False
    dry_run: bool = False
    continue_on_error: bool = False

    def __post_init__(self) -> None:
        if self.end <= self.start:
            raise DUChaptersError("backfill end must be after start")


@dataclass
class BackfillReport:
    """Outcome of a backfill invocation."""

    requested: RunWindow
    planned: list[RunWindow] = field(default_factory=list)
    skipped_already_covered: int = 0
    results: list[RunResult] = field(default_factory=list)
    failures: list[tuple[RunWindow, str]] = field(default_factory=list)

    @property
    def succeeded(self) -> bool:
        return not self.failures

    @property
    def rows_inserted(self) -> int:
        return sum(r.rows_inserted for r in self.results)

    @property
    def rows_updated(self) -> int:
        return sum(r.rows_updated for r in self.results)


class Backfiller:
    """Replays historical windows through the normal pipeline path."""

    def __init__(self, settings: Settings, pipeline: Pipeline) -> None:
        self.settings = settings
        self._pipeline = pipeline

    def plan(self, request: BackfillRequest) -> tuple[list[RunWindow], int]:
        """Return the windows to replay and how many were already covered."""
        step = request.step or self.settings.schedule.interval
        candidates = list(iter_windows(request.start, request.end, step))
        if not request.only_missing:
            return candidates, 0

        with connect(self.settings.database, autocommit=True) as conn:
            covered = RunRepository(conn, self.settings.pipeline_name).successful_windows(
                request.start, request.end
            )

        missing = find_gaps(candidates, covered)
        return missing, len(candidates) - len(missing)

    def execute(self, request: BackfillRequest) -> BackfillReport:
        """Replay the requested period and return a report."""
        planned, already_covered = self.plan(request)
        report = BackfillReport(
            requested=RunWindow(request.start, request.end),
            planned=planned,
            skipped_already_covered=already_covered,
        )
        logger.info(
            "backfill planned: %s window(s) to replay, %s already covered, period %s to %s",
            len(planned),
            already_covered,
            request.start.isoformat(),
            request.end.isoformat(),
        )

        for index, window in enumerate(planned, start=1):
            logger.info("backfill window %s/%s: %s", index, len(planned), window)
            try:
                report.results.append(self._replay(window, request))
            except Exception as exc:
                report.failures.append((window, f"{type(exc).__name__}: {exc}"))
                logger.error("backfill window %s failed: %s", window, exc)
                if not request.continue_on_error:
                    raise

        logger.info(
            "backfill complete: %s window(s) run, %s failed, %s inserted, %s updated",
            len(report.results),
            len(report.failures),
            report.rows_inserted,
            report.rows_updated,
        )
        return report

    def _replay(self, window: RunWindow, request: BackfillRequest) -> RunResult:
        """Execute a single historical window, retrying transient failures.

        A backfill can be hundreds of windows long, so losing the whole run to
        one blip partway through is the failure mode worth avoiding.
        """
        return run_with_retry(
            self._pipeline,
            RunRequest(
                mode=RunMode.BACKFILL,
                trigger="backfill",
                window=window,
                advance_watermark=request.advance_watermark,
                dry_run=request.dry_run,
            ),
            self.settings.retry,
        )
