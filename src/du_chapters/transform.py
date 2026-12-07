"""Validation and normalisation of source features.

Invalid rows are *quarantined*, not dropped and not fatal: a single malformed
chapter should never stop the other 176 from landing. The pipeline then applies
a reject-ratio gate, so a systemic upstream change still fails the run loudly.

This module knows nothing about ArcGIS. The extractor maps source fields onto
domain names, so a renamed upstream column is a one-file change.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable
from datetime import datetime

from du_chapters.models import (
    COORDINATE_PRECISION,
    ChapterRecord,
    RejectedRecord,
    SourceFeature,
    TransformResult,
)
from du_chapters.states import normalise as normalise_state

logger = logging.getLogger(__name__)


def clean_text(value: object) -> str | None:
    """Trim whitespace and collapse empty-ish values to ``None``."""
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def transform_features(
    features: Iterable[SourceFeature],
    *,
    extracted_at: datetime,
    allowed_states: tuple[str, ...],
) -> TransformResult:
    """Validate source features into :class:`ChapterRecord` instances.

    ``allowed_states`` is re-checked here even though the source already filtered
    server-side: it turns a broken filter into a visible rejection rather than
    silent contamination of the destination table.
    """
    records: list[ChapterRecord] = []
    rejected: list[RejectedRecord] = []
    allowed = {code.upper() for code in allowed_states}

    for feature in features:
        try:
            records.append(_build_record(feature, extracted_at, allowed))
        except ValueError as exc:
            rejected.append(RejectedRecord(feature.object_id, str(exc), feature.raw))

    if rejected:
        logger.warning(
            "rejected %s of %s rows, first reason: %s",
            len(rejected),
            len(records) + len(rejected),
            rejected[0].reason,
        )

    return TransformResult(records=records, rejected=rejected)


def _build_record(
    feature: SourceFeature, extracted_at: datetime, allowed: set[str]
) -> ChapterRecord:
    """Validate one feature, raising ``ValueError`` with a specific reason."""
    chapter_id = clean_text(feature.chapter_id)
    if chapter_id is None:
        raise ValueError("missing chapter id")

    chapter_name = clean_text(feature.chapter_name)
    if chapter_name is None:
        raise ValueError("missing chapter name")

    state = normalise_state(feature.state)
    if state is None:
        raise ValueError(f"unrecognised state value: {feature.state!r}")
    if state not in allowed:
        raise ValueError(f"state {state} is outside the configured scope")

    if feature.longitude is None or feature.latitude is None:
        raise ValueError("missing geometry")

    longitude = round(float(feature.longitude), COORDINATE_PRECISION)
    latitude = round(float(feature.latitude), COORDINATE_PRECISION)

    if not -180.0 <= longitude <= 180.0:
        raise ValueError(f"longitude out of range: {longitude}")
    if not -90.0 <= latitude <= 90.0:
        raise ValueError(f"latitude out of range: {latitude}")

    return ChapterRecord(
        object_id=feature.object_id,
        chapter_id=chapter_id,
        chapter_name=chapter_name,
        city=clean_text(feature.city),
        state=state,
        longitude=longitude,
        latitude=latitude,
        source_payload=feature.raw,
        extracted_at=extracted_at,
    )
