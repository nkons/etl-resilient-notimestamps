"""Unit tests for validation, normalisation and change detection."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime
from typing import Any

import pytest

from du_chapters.models import ChapterRecord
from du_chapters.states import normalise as normalise_state
from du_chapters.transform import clean_text, transform_features
from tests.conftest import make_feature

EXTRACTED_AT = datetime(2026, 9, 11, 12, 0, tzinfo=UTC)


def transform(features, states=("CA",)):
    return transform_features(features, extracted_at=EXTRACTED_AT, allowed_states=states)


class TestCleanText:
    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            ("  UC Davis  ", "UC Davis"),
            ("", None),
            ("   ", None),
            (None, None),
            (123, "123"),
        ],
    )
    def test_normalises_values(self, value, expected) -> None:
        assert clean_text(value) == expected


class TestNormaliseState:
    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            ("CA", "CA"),
            ("ca", "CA"),
            ("  Ca  ", "CA"),
            ("California", "CA"),
            ("CALIFORNIA", "CA"),
            ("Washington", "WA"),
            ("Atlantis", None),
            ("", None),
            (None, None),
        ],
    )
    def test_accepts_codes_and_full_names(self, value, expected) -> None:
        """The source column is free text, so both conventions must work."""
        assert normalise_state(value) == expected


class TestRowHash:
    BASE = ChapterRecord(
        object_id=1,
        chapter_id="CA001",
        chapter_name="UC Davis",
        city="Davis",
        state="CA",
        longitude=-121.7405,
        latitude=38.5449,
        source_payload={},
        extracted_at=EXTRACTED_AT,
    )

    def _hash(self, **overrides: Any) -> str:
        return replace(self.BASE, **overrides).row_hash

    def test_is_stable_for_identical_input(self) -> None:
        assert self._hash() == self._hash()

    @pytest.mark.parametrize(
        ("field", "value"),
        [
            ("chapter_name", "UC Davis Aggies"),
            ("city", "Sacramento"),
            ("longitude", -121.7406),
            ("latitude", 38.5450),
        ],
    )
    def test_changes_when_a_business_field_changes(self, field, value) -> None:
        assert self._hash(**{field: value}) != self._hash()

    def test_ignores_float_noise_below_the_precision_limit(self) -> None:
        """Sub-centimetre jitter must not present as a change every run."""
        assert self._hash(longitude=-121.74050000001) == self._hash()

    def test_field_boundaries_cannot_be_forged(self) -> None:
        """Concatenating fields differently must not collide."""
        assert self._hash(chapter_id="CA", chapter_name="001UC Davis") != self._hash(
            chapter_id="CA001", chapter_name="UC Davis"
        )


class TestTransformFeatures:
    def test_accepts_a_valid_feature(self) -> None:
        result = transform([make_feature(1)])
        assert len(result.records) == 1
        assert not result.rejected

        record = result.records[0]
        assert record.chapter_id == "CA001"
        assert record.state == "CA"
        assert record.extracted_at == EXTRACTED_AT
        assert record.source_payload["attributes"]["OBJECTID"] == 1

    def test_normalises_a_full_state_name(self) -> None:
        result = transform([make_feature(1, state="California")])
        assert result.records[0].state == "CA"

    @pytest.mark.parametrize(
        ("overrides", "reason"),
        [
            ({"chapter_id": ""}, "missing chapter id"),
            ({"name": "  "}, "missing chapter name"),
            ({"state": "Atlantis"}, "unrecognised state"),
            ({"longitude": None}, "missing geometry"),
            ({"latitude": None}, "missing geometry"),
            ({"longitude": 999.0}, "longitude out of range"),
            ({"latitude": -91.0}, "latitude out of range"),
        ],
    )
    def test_quarantines_invalid_rows_with_a_specific_reason(self, overrides, reason) -> None:
        result = transform([make_feature(1, **overrides)])
        assert not result.records
        assert len(result.rejected) == 1
        assert reason in result.rejected[0].reason

    def test_rejects_a_state_outside_the_configured_scope(self) -> None:
        """Defence in depth against a broken server-side WHERE clause."""
        result = transform([make_feature(1, state="OR")], states=("CA",))
        assert not result.records
        assert "outside the configured scope" in result.rejected[0].reason

    def test_one_bad_row_does_not_block_the_good_ones(self) -> None:
        result = transform([make_feature(1), make_feature(2, chapter_id=""), make_feature(3)])
        assert len(result.records) == 2
        assert len(result.rejected) == 1
        assert result.reject_ratio == pytest.approx(1 / 3)

    def test_rejected_rows_retain_the_raw_payload_for_triage(self) -> None:
        result = transform([make_feature(7, chapter_id="")])
        rejected = result.rejected[0]
        assert rejected.object_id == 7
        assert rejected.payload["attributes"]["OBJECTID"] == 7

    def test_city_is_optional(self) -> None:
        result = transform([make_feature(1, city=None)])
        assert result.records[0].city is None

    def test_empty_input_is_not_an_error(self) -> None:
        result = transform([])
        assert result.total == 0
        assert result.reject_ratio == 0.0
