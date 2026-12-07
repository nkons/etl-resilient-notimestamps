"""Ingestion-window arithmetic.

Pure functions, no I/O, so the scheduling rules that decide "what does this run
cover, and should it be incremental or a reconcile?" are unit-testable without a
database or an HTTP server.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from datetime import datetime, timedelta

from du_chapters.config import SchedulePolicy
from du_chapters.models import PipelineState, RunMode, RunPlan, RunWindow


def plan_run(
    now: datetime,
    state: PipelineState,
    requested: RunMode | None,
    policy: SchedulePolicy,
) -> RunPlan:
    """Decide what this run covers and how it reads the source.

    An incremental run only sees rows with a *new* ``OBJECTID``, because the
    source has no edit timestamp. Updates and deletes stay invisible until a full
    reconcile, which is why one is scheduled periodically and forced after a gap.
    """
    start = state.last_success_at or policy.initial_load_start
    # Clock skew between scheduler and database: collapse rather than invert.
    window = RunWindow(min(start, now), now)

    def plan(mode: RunMode, reason: str) -> RunPlan:
        return RunPlan(mode=mode, reason=reason, window=window)

    if requested is not None and requested is not RunMode.INCREMENTAL:
        return plan(requested, "explicitly_requested")
    if state.last_success_at is None:
        return plan(RunMode.FULL, "initial_load")
    if state.last_full_reconcile_at is None:
        return plan(RunMode.FULL, "no_previous_reconcile")
    if now - state.last_full_reconcile_at >= timedelta(hours=policy.reconcile_interval_hours):
        return plan(RunMode.FULL, "reconcile_due")
    if now - state.last_success_at >= timedelta(hours=policy.catchup_threshold_hours):
        # A long outage may have hidden updates and deletes, so re-sync fully
        # rather than trusting the OBJECTID anchor.
        return plan(RunMode.FULL, "catchup_after_gap")
    return plan(RunMode.INCREMENTAL, "incremental")


def iter_windows(start: datetime, end: datetime, step: timedelta) -> Iterator[RunWindow]:
    """Yield consecutive half-open windows covering ``[start, end)``.

    The final window is clipped so it never extends past ``end``.
    """
    if step <= timedelta(0):
        raise ValueError("step must be positive")

    cursor = start
    while cursor < end:
        nxt = min(cursor + step, end)
        yield RunWindow(cursor, nxt)
        cursor = nxt


def merge_windows(windows: Iterable[RunWindow]) -> list[RunWindow]:
    """Collapse overlapping or touching windows into a minimal covering set."""
    merged: list[RunWindow] = []
    for window in sorted(windows, key=lambda w: (w.start, w.end)):
        if merged and window.start <= merged[-1].end:
            if window.end > merged[-1].end:
                merged[-1] = RunWindow(merged[-1].start, window.end)
        else:
            merged.append(window)
    return merged


def find_gaps(candidates: Iterable[RunWindow], covered: Iterable[RunWindow]) -> list[RunWindow]:
    """Return the candidate windows not fully covered by a successful run.

    Containment must be total: a window only half-covered by a run that failed
    part way through still needs replaying.
    """
    merged = merge_windows(covered)

    def is_covered(window: RunWindow) -> bool:
        return any(block.start <= window.start and block.end >= window.end for block in merged)

    return [window for window in candidates if not is_covered(window)]
