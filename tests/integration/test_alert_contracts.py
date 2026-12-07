"""The alert filters in Terraform are coupled to log lines in this package.

Nothing else enforces that coupling: if a log message is reworded, the Cloud
Monitoring filter silently stops matching and the alert goes quiet rather than
failing loudly. These tests parse the real Terraform and run the real pipeline,
so a reworded message breaks the build instead of the alerting.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Iterator, Sequence
from datetime import UTC, datetime
from pathlib import Path

import pytest

from du_chapters.config import Settings
from du_chapters.models import SourceFeature
from du_chapters.pipeline import Pipeline
from tests.conftest import StubSourceClient, make_feature

pytestmark = pytest.mark.integration

MONITORING_TF = Path(__file__).parents[2] / "terraform" / "monitoring.tf"
NOW = datetime(2026, 9, 11, 12, 0, tzinfo=UTC)


def terraform() -> str:
    return MONITORING_TF.read_text()


def log_messages(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [record.getMessage() for record in caplog.records]


def text_payload_filters(resource: str) -> list[str]:
    """Extract the `textPayload:"..."` tokens from one logging metric block."""
    block = re.search(
        rf'resource "google_logging_metric" "{resource}" \{{(.*?)\n\}}',
        terraform(),
        re.S,
    )
    assert block, f"no logging metric named {resource}"
    return re.findall(r'textPayload:"([^"]+)"', block.group(1))


class TestFailureAlertContract:
    def test_terraform_declares_a_text_filter(self) -> None:
        assert text_payload_filters("run_failures") == ["failed"]

    def test_a_failing_run_emits_a_line_that_filter_matches(
        self, settings: Settings, caplog: pytest.LogCaptureFixture
    ) -> None:
        class Exploding(StubSourceClient):
            def iter_features(
                self, states: Sequence[str], *, min_object_id: int = 0
            ) -> Iterator[SourceFeature]:
                raise RuntimeError("upstream on fire")

        with caplog.at_level(logging.INFO), pytest.raises(RuntimeError):
            Pipeline(settings, client=Exploding([]), clock=lambda: NOW).run()

        token = text_payload_filters("run_failures")[0]
        assert any(token in message for message in log_messages(caplog)), (
            f"no log line contains {token!r}; the failure alert would never fire"
        )

    def test_a_successful_run_does_not_match_it(
        self, settings: Settings, stub_client: StubSourceClient, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Otherwise every healthy run would page someone."""
        stub_client.set_features([make_feature(1)])
        with caplog.at_level(logging.INFO):
            Pipeline(settings, client=stub_client, clock=lambda: NOW).run()

        token = text_payload_filters("run_failures")[0]
        assert not any(token in message for message in log_messages(caplog))


class TestFreshnessAlertContract:
    def test_terraform_declares_a_value_extractor(self) -> None:
        assert "freshness_seconds=" in text_payload_filters("table_freshness")[0]

    def test_the_extractor_regex_parses_a_real_log_line(
        self, settings: Settings, stub_client: StubSourceClient, caplog: pytest.LogCaptureFixture
    ) -> None:
        stub_client.set_features([make_feature(1)])
        with caplog.at_level(logging.INFO):
            Pipeline(settings, client=stub_client, clock=lambda: NOW).run()

        extractor = re.search(
            r'value_extractor\s*=\s*"REGEXP_EXTRACT\(textPayload, \\"(.+?)\\"\)"', terraform()
        )
        assert extractor, "no value_extractor declared for the freshness metric"
        pattern = re.compile(extractor.group(1))

        matches = [m.group(1) for message in log_messages(caplog) if (m := pattern.search(message))]
        assert matches, "the freshness metric would extract nothing from a real run"
        assert int(matches[0]) >= 0

    def test_a_dry_run_reports_no_freshness(
        self, settings: Settings, stub_client: StubSourceClient, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A rolled-back run must not feed the freshness metric."""
        from du_chapters.models import RunRequest

        stub_client.set_features([make_feature(1)])
        with caplog.at_level(logging.INFO):
            Pipeline(settings, client=stub_client, clock=lambda: NOW).run(RunRequest(dry_run=True))

        assert not any("freshness_seconds=" in m for m in log_messages(caplog))


class TestAlertPolicyShape:
    def test_both_policies_email_at_warning_severity(self) -> None:
        policies = re.findall(
            r'resource "google_monitoring_alert_policy" "(\w+)" \{(.*?)\n\}', terraform(), re.S
        )
        assert {name for name, _ in policies} == {"run_failed", "table_stale"}
        for name, body in policies:
            assert 'severity     = "WARNING"' in body, f"{name} is not a warning"
            assert "notification_channels = local.notification_channels" in body

    def test_staleness_policy_covers_absence_as_well_as_threshold(self) -> None:
        """A threshold alone cannot fire when the pipeline stops reporting."""
        block = re.search(
            r'resource "google_monitoring_alert_policy" "table_stale" \{(.*?)\n\}',
            terraform(),
            re.S,
        )
        assert block
        assert "condition_threshold" in block.group(1)
        assert "condition_absent" in block.group(1)
