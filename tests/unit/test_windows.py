"""Unit tests for window arithmetic and run-mode planning."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from itertools import pairwise

import pytest

from du_chapters.config import SchedulePolicy
from du_chapters.models import PipelineState, RunMode, RunWindow
from du_chapters.windows import find_gaps, iter_windows, merge_windows, plan_run

NOW = datetime(2026, 9, 11, 12, 0, tzinfo=UTC)
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


POLICY = SchedulePolicy(
    initial_load_start=EPOCH, reconcile_interval_hours=24, catchup_threshold_hours=24
)


def state(**kwargs: object) -> PipelineState:
    defaults: dict[str, object] = {"pipeline_name": "test"}
    defaults.update(kwargs)
    return PipelineState(**defaults)  # type: ignore[arg-type]


def plan(requested: RunMode | None = None, **anchor: object):
    return plan_run(NOW, state(**anchor), requested, POLICY)


class TestWindowResolution:
    def test_first_run_starts_at_configured_origin(self) -> None:
        assert plan().window == RunWindow(start=EPOCH, end=NOW)

    def test_subsequent_run_resumes_from_the_anchor(self) -> None:
        anchor = NOW - timedelta(hours=1)
        assert plan(last_success_at=anchor).window == RunWindow(start=anchor, end=NOW)

    def test_anchor_ahead_of_now_collapses_rather_than_inverting(self) -> None:
        """Clock skew must not produce a window with end < start."""
        window = plan(last_success_at=NOW + timedelta(hours=3)).window
        assert window.start == window.end == NOW


class TestModePlanning:
    def test_no_anchor_means_initial_full_load(self) -> None:
        result = plan()
        assert result.mode is RunMode.FULL
        assert result.reason == "initial_load"

    def test_recent_anchor_and_recent_reconcile_stays_incremental(self) -> None:
        result = plan(
            last_success_at=NOW - timedelta(hours=1),
            last_full_reconcile_at=NOW - timedelta(hours=2),
        )
        assert result.mode is RunMode.INCREMENTAL
        assert result.reason == "incremental"

    def test_stale_reconcile_is_promoted_to_full(self) -> None:
        result = plan(
            last_success_at=NOW - timedelta(hours=1),
            last_full_reconcile_at=NOW - timedelta(hours=25),
        )
        assert result.mode is RunMode.FULL
        assert result.reason == "reconcile_due"

    def test_long_outage_triggers_catchup_reconcile(self) -> None:
        """After a gap, the OBJECTID anchor alone cannot be trusted."""
        result = plan(
            last_success_at=NOW - timedelta(hours=30),
            last_full_reconcile_at=NOW - timedelta(hours=2),
        )
        assert result.mode is RunMode.FULL
        assert result.reason == "catchup_after_gap"

    def test_explicit_request_wins(self) -> None:
        result = plan(
            RunMode.FULL,
            last_success_at=NOW - timedelta(hours=1),
            last_full_reconcile_at=NOW - timedelta(hours=1),
        )
        assert result.mode is RunMode.FULL
        assert result.reason == "explicitly_requested"


class TestIterWindows:
    def test_splits_a_period_into_equal_windows(self) -> None:
        windows = list(iter_windows(NOW, NOW + timedelta(hours=3), timedelta(hours=1)))
        assert len(windows) == 3
        assert windows[0].start == NOW
        assert windows[-1].end == NOW + timedelta(hours=3)

    def test_final_window_is_clipped_to_the_period_end(self) -> None:
        windows = list(iter_windows(NOW, NOW + timedelta(minutes=90), timedelta(hours=1)))
        assert len(windows) == 2
        assert windows[1].duration_hours == pytest.approx(0.5)

    def test_windows_are_contiguous(self) -> None:
        windows = list(iter_windows(NOW, NOW + timedelta(hours=5), timedelta(hours=1)))
        for earlier, later in pairwise(windows):
            assert earlier.end == later.start

    def test_empty_period_yields_nothing(self) -> None:
        assert list(iter_windows(NOW, NOW, timedelta(hours=1))) == []

    def test_non_positive_step_is_rejected(self) -> None:
        with pytest.raises(ValueError, match="step must be positive"):
            list(iter_windows(NOW, NOW + timedelta(hours=1), timedelta(0)))


class TestGapDetection:
    def test_merges_contiguous_windows(self) -> None:
        merged = merge_windows(
            [
                RunWindow(NOW, NOW + timedelta(hours=1)),
                RunWindow(NOW + timedelta(hours=1), NOW + timedelta(hours=2)),
            ]
        )
        assert len(merged) == 1
        assert merged[0].end == NOW + timedelta(hours=2)

    def test_returns_only_uncovered_windows(self) -> None:
        candidates = list(iter_windows(NOW, NOW + timedelta(hours=3), timedelta(hours=1)))
        covered = [RunWindow(NOW, NOW + timedelta(hours=1))]
        gaps = find_gaps(candidates, covered)
        assert len(gaps) == 2
        assert gaps[0].start == NOW + timedelta(hours=1)

    def test_partial_coverage_still_counts_as_a_gap(self) -> None:
        """A run that only covered half a window did not cover it."""
        candidate = RunWindow(NOW, NOW + timedelta(hours=1))
        covered = [RunWindow(NOW, NOW + timedelta(minutes=30))]
        assert find_gaps([candidate], covered) == [candidate]

    def test_nothing_covered_means_everything_is_a_gap(self) -> None:
        candidates = list(iter_windows(NOW, NOW + timedelta(hours=2), timedelta(hours=1)))
        assert find_gaps(candidates, []) == candidates
