"""Unit tests for the ArcGIS client, using mocked HTTP."""

from __future__ import annotations

import httpx
import pytest
import respx

from du_chapters.config import SourceConfig
from du_chapters.errors import PermanentSourceError, RetryableSourceError
from du_chapters.extract import ArcGISClient, build_state_where

LAYER_URL = "https://example.test/arcgis/rest/services/Chapters/FeatureServer/0"
QUERY_URL = f"{LAYER_URL}/query"


def client(**overrides) -> ArcGISClient:
    """Client with negligible backoff so retry tests stay fast."""
    defaults = {
        "layer_url": LAYER_URL,
        "page_size": 2,
        "max_attempts": 3,
        "backoff_initial_seconds": 0.001,
        "backoff_max_seconds": 0.002,
    }
    return ArcGISClient(SourceConfig(**{**defaults, **overrides}))


def feature(object_id: int, state: str = "CA") -> dict:
    return {
        "attributes": {
            "OBJECTID": object_id,
            "ChapterID": f"CA{object_id:03d}",
            "University_Chapter": f"University {object_id}",
            "City": "Testville",
            "State": state,
        },
        "geometry": {"x": -121.0, "y": 38.0},
    }


def page(features: list[dict], exceeded: bool = False) -> httpx.Response:
    return httpx.Response(200, json={"features": features, "exceededTransferLimit": exceeded})


class TestBuildStateWhere:
    def test_matches_both_code_and_full_name(self) -> None:
        where = build_state_where(("CA",))
        assert "'CA'" in where
        assert "'CALIFORNIA'" in where
        assert where.startswith("UPPER(State) IN (")

    def test_supports_multiple_states(self) -> None:
        where = build_state_where(("CA", "OR", "WA"))
        for token in ("'CA'", "'OR'", "'WA'", "'OREGON'", "'WASHINGTON'"):
            assert token in where

    @pytest.mark.parametrize("bad", ["C", "CAL", "C'", "1A", ""])
    def test_rejects_anything_that_is_not_a_two_letter_code(self, bad) -> None:
        """These values are interpolated into SQL, so the guard matters."""
        with pytest.raises(ValueError, match="invalid state code"):
            build_state_where((bad,))

    def test_requires_at_least_one_state(self) -> None:
        with pytest.raises(ValueError, match="at least one state"):
            build_state_where(())


class TestPagination:
    @respx.mock
    def test_walks_pages_until_a_short_page(self) -> None:
        respx.post(QUERY_URL).mock(
            side_effect=[
                page([feature(1), feature(2)], exceeded=True),
                page([feature(3)]),
            ]
        )
        with client() as api:
            features = list(api.iter_features(["CA"]))

        assert [f.object_id for f in features] == [1, 2, 3]

    @respx.mock
    def test_stops_when_a_page_comes_back_empty(self) -> None:
        respx.post(QUERY_URL).mock(
            side_effect=[page([feature(1), feature(2)], exceeded=True), page([])]
        )
        with client() as api:
            assert len(list(api.iter_features(["CA"]))) == 2

    @respx.mock
    def test_uses_keyset_paging_not_offsets(self) -> None:
        """Each page must ask for OBJECTIDs above the last one seen."""
        route = respx.post(QUERY_URL).mock(
            side_effect=[
                page([feature(10), feature(11)], exceeded=True),
                page([feature(12)]),
            ]
        )
        with client() as api:
            list(api.iter_features(["CA"]))

        first = dict(httpx.QueryParams(route.calls[0].request.content.decode()))
        second = dict(httpx.QueryParams(route.calls[1].request.content.decode()))
        assert "OBJECTID > 0" in first["where"]
        assert "OBJECTID > 11" in second["where"]
        assert "resultOffset" not in second

    @respx.mock
    def test_honours_the_starting_anchor(self) -> None:
        route = respx.post(QUERY_URL).mock(return_value=page([]))
        with client() as api:
            list(api.iter_features(["CA"], min_object_id=42))

        body = dict(httpx.QueryParams(route.calls[0].request.content.decode()))
        assert "OBJECTID > 42" in body["where"]

    @respx.mock
    def test_runaway_pagination_is_capped(self) -> None:
        """A source that always claims truncation must not loop forever."""
        respx.post(QUERY_URL).mock(return_value=page([feature(1), feature(2)], exceeded=True))
        with client(max_pages=3) as api, pytest.raises(PermanentSourceError, match="max_pages"):
            list(api.iter_features(["CA"]))

    @respx.mock
    def test_requests_wgs84_and_explicit_fields(self) -> None:
        route = respx.post(QUERY_URL).mock(return_value=page([]))
        with client() as api:
            list(api.iter_features(["CA"]))

        body = dict(httpx.QueryParams(route.calls[0].request.content.decode()))
        assert body["outSR"] == "4326"
        assert body["outFields"] == "OBJECTID,ChapterID,University_Chapter,City,State"
        assert body["returnGeometry"] == "true"


class TestErrorHandling:
    @respx.mock
    def test_in_band_error_on_http_200_is_surfaced(self) -> None:
        """ArcGIS reports failures inside a 200 body; a status check alone lies."""
        respx.post(QUERY_URL).mock(
            return_value=httpx.Response(
                200,
                json={"error": {"code": 400, "message": "Invalid field: Nope"}},
            )
        )
        with client() as api, pytest.raises(PermanentSourceError, match="Invalid field"):
            list(api.iter_features(["CA"]))

    @respx.mock
    def test_in_band_server_error_is_retried(self) -> None:
        respx.post(QUERY_URL).mock(
            side_effect=[
                httpx.Response(200, json={"error": {"code": 500, "message": "boom"}}),
                page([feature(1)]),
            ]
        )
        with client() as api:
            assert len(list(api.iter_features(["CA"]))) == 1

    @respx.mock
    def test_http_500_is_retried_then_succeeds(self) -> None:
        respx.post(QUERY_URL).mock(side_effect=[httpx.Response(503), page([feature(1)])])
        with client() as api:
            assert len(list(api.iter_features(["CA"]))) == 1

    @respx.mock
    def test_rate_limiting_is_retried(self) -> None:
        respx.post(QUERY_URL).mock(side_effect=[httpx.Response(429), page([feature(1)])])
        with client() as api:
            assert len(list(api.iter_features(["CA"]))) == 1

    @respx.mock
    def test_client_error_is_not_retried(self) -> None:
        route = respx.post(QUERY_URL).mock(return_value=httpx.Response(404))
        with client() as api, pytest.raises(PermanentSourceError):
            list(api.iter_features(["CA"]))
        assert route.call_count == 1

    @respx.mock
    def test_timeouts_are_retried_then_give_up(self) -> None:
        route = respx.post(QUERY_URL).mock(side_effect=httpx.ConnectTimeout("slow"))
        with client(max_attempts=3) as api, pytest.raises(RetryableSourceError):
            list(api.iter_features(["CA"]))
        assert route.call_count == 3

    @respx.mock
    def test_non_json_body_is_treated_as_transient(self) -> None:
        respx.post(QUERY_URL).mock(
            side_effect=[
                httpx.Response(200, text="<html>gateway error</html>"),
                page([feature(1)]),
            ]
        )
        with client() as api:
            assert len(list(api.iter_features(["CA"]))) == 1

    @respx.mock
    def test_feature_without_an_object_id_is_rejected(self) -> None:
        respx.post(QUERY_URL).mock(return_value=page([{"attributes": {"ChapterID": "CA001"}}]))
        with client() as api, pytest.raises(PermanentSourceError, match="OBJECTID"):
            list(api.iter_features(["CA"]))

    @respx.mock
    def test_null_geometry_survives_extraction(self) -> None:
        """Extraction stays permissive; the transform layer decides validity."""
        respx.post(QUERY_URL).mock(
            return_value=page([{"attributes": {"OBJECTID": 1}, "geometry": None}])
        )
        with client() as api:
            features = list(api.iter_features(["CA"]))
        assert features[0].longitude is None


class TestCount:
    @respx.mock
    def test_count_returns_the_row_count(self) -> None:
        respx.post(QUERY_URL).mock(return_value=httpx.Response(200, json={"count": 177}))
        with client() as api:
            assert api.count(["CA"]) == 177
