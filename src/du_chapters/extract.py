"""Extraction from the Ducks Unlimited ArcGIS feature service.

Three things about this API drive the design:

1. It answers errors with **HTTP 200** and an ``{"error": {...}}`` body, so the
   status code alone is not a success signal.
2. It caps every response at ``maxRecordCount`` (1000) and flags truncation with
   ``exceededTransferLimit``, so paging is mandatory even for small layers.
3. It exposes **no edit-timestamp field** (see ``docs/architecture.md``), so the
   only server-side incremental filter available is ``OBJECTID``.

Paging is keyset-based (``OBJECTID > cursor``) rather than offset-based, which
stays correct if rows are inserted while we are walking the layer.
"""

from __future__ import annotations

import logging
from collections.abc import Iterator, Sequence
from types import TracebackType
from typing import Any, Self

import httpx
from tenacity import (
    RetryCallState,
    Retrying,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential_jitter,
)

from du_chapters.config import SourceConfig
from du_chapters.errors import PermanentSourceError, RetryableSourceError
from du_chapters.models import SourceFeature
from du_chapters.states import FULL_NAMES, is_code

logger = logging.getLogger(__name__)

# --- Source schema ----------------------------------------------------------
# Pinned explicitly rather than requesting "*", so upstream schema drift shows up
# as a clear error instead of silently changing what we load.
OID_FIELD = "OBJECTID"
FIELD_CHAPTER_ID = "ChapterID"
FIELD_CHAPTER_NAME = "University_Chapter"
FIELD_CITY = "City"
FIELD_STATE = "State"

OUT_FIELDS: tuple[str, ...] = (
    OID_FIELD,
    FIELD_CHAPTER_ID,
    FIELD_CHAPTER_NAME,
    FIELD_CITY,
    FIELD_STATE,
)

# WGS84. Requested explicitly so coordinates never arrive in Web Mercator.
OUTPUT_SRID = 4326


def build_state_where(states: Sequence[str]) -> str:
    """Build a tolerant, case-insensitive state filter.

    The layer is a hosted view whose ``State`` column is free text, so it may hold
    either ``CA`` or ``California``. Matching both is cheaper than discovering the
    convention changed when a run silently returns zero rows.
    """
    if not states:
        raise ValueError("at least one state code is required")

    literals: list[str] = []
    for code in states:
        if not is_code(code):
            # Values are interpolated into SQL, so the contract is enforced here
            # as well as in Settings.
            raise ValueError(f"invalid state code: {code!r}")
        upper = code.upper()
        literals.append(f"'{upper}'")
        if full_name := FULL_NAMES.get(upper):
            literals.append(f"'{full_name}'")

    return f"UPPER({FIELD_STATE}) IN ({', '.join(literals)})"


class ArcGISClient:
    """Thin, retrying client for a single ArcGIS feature layer."""

    def __init__(self, config: SourceConfig, *, client: httpx.Client | None = None) -> None:
        self.config = config
        self.query_url = f"{config.layer_url.rstrip('/')}/query"
        self._owns_client = client is None
        self._client = client or httpx.Client(
            timeout=httpx.Timeout(config.timeout_seconds, connect=config.connect_timeout_seconds),
            headers={"User-Agent": config.user_agent, "Accept": "application/json"},
            follow_redirects=True,
        )

    # -- lifecycle -----------------------------------------------------------

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def close(self) -> None:
        """Close the underlying HTTP client if this instance created it."""
        if self._owns_client:
            self._client.close()

    # -- public API ----------------------------------------------------------

    def count(self, states: Sequence[str]) -> int:
        """Return the number of features in scope for ``states``."""
        payload = self._request({"where": build_state_where(states), "returnCountOnly": "true"})
        return int(payload.get("count", 0))

    def iter_features(
        self, states: Sequence[str], *, min_object_id: int = 0
    ) -> Iterator[SourceFeature]:
        """Yield in-scope features with ``OBJECTID > min_object_id``.

        Pages are walked by keyset, so a feature inserted mid-scan can never cause
        another feature to be skipped.
        """
        where = build_state_where(states)
        cursor = min_object_id
        pages = 0
        emitted = 0

        while True:
            if pages >= self.config.max_pages:
                raise PermanentSourceError(
                    f"pagination exceeded max_pages={self.config.max_pages}; "
                    "refusing to loop indefinitely"
                )

            page_where = f"({where}) AND {OID_FIELD} > {cursor}"
            payload = self._request(
                {
                    "where": page_where,
                    "outFields": ",".join(OUT_FIELDS),
                    "returnGeometry": "true",
                    "outSR": str(OUTPUT_SRID),
                    "orderByFields": f"{OID_FIELD} ASC",
                    "resultRecordCount": str(self.config.page_size),
                }
            )

            features = payload.get("features") or []
            if not features:
                break

            pages += 1
            for raw in features:
                feature = self._parse_feature(raw)
                cursor = max(cursor, feature.object_id)
                emitted += 1
                yield feature

            logger.debug("page %s fetched: %s rows, cursor=%s", pages, len(features), cursor)

            # A short page that was not flagged as truncated is the last page.
            if len(features) < self.config.page_size and not payload.get("exceededTransferLimit"):
                break

        logger.info(
            "extract complete: %s rows over %s pages, max OBJECTID=%s", emitted, pages, cursor
        )

    # -- internals -----------------------------------------------------------

    @staticmethod
    def _parse_feature(raw: dict[str, Any]) -> SourceFeature:
        """Convert one ArcGIS feature into a :class:`SourceFeature`."""
        attributes = raw.get("attributes")
        if not isinstance(attributes, dict):
            raise PermanentSourceError(f"feature has no attributes object: {raw!r}")

        object_id = attributes.get(OID_FIELD)
        if object_id is None:
            raise PermanentSourceError(f"feature is missing {OID_FIELD}: {attributes!r}")

        geometry = raw.get("geometry") or {}
        longitude = geometry.get("x")
        latitude = geometry.get("y")

        return SourceFeature(
            object_id=int(object_id),
            chapter_id=attributes.get(FIELD_CHAPTER_ID),
            chapter_name=attributes.get(FIELD_CHAPTER_NAME),
            city=attributes.get(FIELD_CITY),
            state=attributes.get(FIELD_STATE),
            longitude=float(longitude) if longitude is not None else None,
            latitude=float(latitude) if latitude is not None else None,
            raw=raw,
        )

    def _request(self, params: dict[str, str]) -> dict[str, Any]:
        """POST a query, retrying transient failures with jittered backoff."""
        retryer: Retrying = Retrying(
            retry=retry_if_exception_type(RetryableSourceError),
            wait=wait_exponential_jitter(
                multiplier=self.config.backoff_initial_seconds, max=self.config.backoff_max_seconds
            ),
            stop=stop_after_attempt(self.config.max_attempts),
            before_sleep=_log_retry,
            reraise=True,
        )
        return retryer(self._request_once, params)

    def _request_once(self, params: dict[str, str]) -> dict[str, Any]:
        body = {"f": "json", **params}
        try:
            # POST keeps long WHERE clauses off the URL, where they would hit
            # gateway length limits.
            response = self._client.post(self.query_url, data=body)
        except (httpx.TimeoutException, httpx.NetworkError, httpx.RemoteProtocolError) as exc:
            raise RetryableSourceError(f"transport error calling {self.query_url}: {exc}") from exc

        if response.status_code == 429 or response.status_code >= 500:
            raise RetryableSourceError(
                f"source returned HTTP {response.status_code} for {self.query_url}"
            )
        if response.status_code >= 400:
            raise PermanentSourceError(
                f"source returned HTTP {response.status_code} for {self.query_url}: "
                f"{response.text[:500]}"
            )

        try:
            payload = response.json()
        except ValueError as exc:
            # Usually an HTML error page injected by a proxy; worth one more try.
            raise RetryableSourceError(f"source returned non-JSON body: {exc}") from exc

        if not isinstance(payload, dict):
            raise PermanentSourceError(f"unexpected payload type: {type(payload).__name__}")

        self._raise_for_inband_error(payload)
        return payload

    @staticmethod
    def _raise_for_inband_error(payload: dict[str, Any]) -> None:
        """ArcGIS reports failures inside a 200 response; surface them as errors."""
        error = payload.get("error")
        if not error:
            return

        code = int(error.get("code", 0)) if str(error.get("code", "")).isdigit() else 0
        message = error.get("message", "unknown ArcGIS error")
        details = "; ".join(error.get("details") or [])
        text = f"ArcGIS error {code}: {message} {details}".strip()

        if code == 429 or code >= 500:
            raise RetryableSourceError(text)
        raise PermanentSourceError(text)


def _log_retry(state: RetryCallState) -> None:
    """Log each backoff so retry storms are visible in production."""
    exc = state.outcome.exception() if state.outcome else None
    logger.warning("source retry %s after %.2fs: %s", state.attempt_number, state.idle_for, exc)
