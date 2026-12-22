"""API tests with a stubbed executor: request validation (422), the `now`
reference time, OpenAPI/docs and /health.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import pytest

from src.backend.tests.conftest import (
    FailingCache,
    MemoryCache,
    StubAnalytics,
)


EXPECTED_ROUTES = {
    "/health": {"get"},
    "/analytics/taxi-pickups-by-hour": {"post"},
    "/analytics/busiest-pickup-zones": {"post"},
    "/analytics/flights-landing-soon": {"post"},
    "/analytics/flights-landed-by-hour": {"post"},
}


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"days": 0},
        {"days": -1},
        {"days": "seven"},
        {"days": None},
        {"days": 1, "zone": 0},
        {"days": 1, "zone": 9999},
    ],
)
def test_taxi_pickups_by_hour_validates_request_body(
    open_api_client: Any,
    payload: dict[str, Any],
) -> None:
    analytics = StubAnalytics()
    with open_api_client(analytics=analytics) as (client, _cache, _analytics):
        response = client.post(
            "/analytics/taxi-pickups-by-hour",
            json=payload,
        )

    assert response.status_code == 422
    assert analytics.calls == []


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"days": 0},
        {"days": -1},
        {"days": "three"},
        {"days": None},
        {"hours": 0},
        {"days": 1, "hours": 1},
    ],
)
def test_busiest_pickup_zones_validates_request_body(
    open_api_client: Any,
    payload: dict[str, Any],
) -> None:
    analytics = StubAnalytics()
    with open_api_client(analytics=analytics) as (client, _cache, _analytics):
        response = client.post(
            "/analytics/busiest-pickup-zones",
            json=payload,
        )

    assert response.status_code == 422
    assert analytics.calls == []


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"minutes": 0},
        {"minutes": -1},
        {"minutes": "soon"},
        {"minutes": None},
    ],
)
def test_flights_landing_soon_validates_request_body(
    open_api_client: Any,
    payload: dict[str, Any],
) -> None:
    analytics = StubAnalytics()
    with open_api_client(analytics=analytics) as (client, _cache, _analytics):
        response = client.post(
            "/analytics/flights-landing-soon",
            json=payload,
        )

    assert response.status_code == 422
    assert analytics.calls == []


def test_uses_now_from_request_body(open_api_client: Any) -> None:
    analytics = StubAnalytics(result=[])
    with open_api_client(analytics=analytics) as (client, _cache, _analytics):
        response = client.post(
            "/analytics/flights-landing-soon",
            json={
                "minutes": 120,
                "now": "2026-12-14T13:00:10.123456+01:00",
            },
        )

    assert response.status_code == 200
    assert analytics.calls[0].cache_key == (
        "analytics:flights-landing-soon:120:"
        "2026-12-14T12:00:10.123456+00:00"
    )


def test_uses_current_time_when_now_is_omitted(open_api_client: Any) -> None:
    analytics = StubAnalytics(result=[])
    before = datetime.now(timezone.utc)
    with open_api_client(analytics=analytics) as (client, _cache, _analytics):
        response = client.post(
            "/analytics/flights-landing-soon",
            json={"minutes": 120},
        )
    after = datetime.now(timezone.utc)

    assert response.status_code == 200
    assert before <= analytics.calls[0]._now <= after


@pytest.mark.parametrize(
    ("path", "payload"),
    [
        ("/analytics/taxi-pickups-by-hour", {"days": 1}),
        ("/analytics/busiest-pickup-zones", {"days": 1}),
        ("/analytics/flights-landing-soon", {"minutes": 120}),
    ],
)
def test_rejects_now_without_timezone(
    open_api_client: Any,
    path: str,
    payload: dict[str, Any],
) -> None:
    analytics = StubAnalytics()
    with open_api_client(analytics=analytics) as (client, _cache, _analytics):
        response = client.post(
            path,
            json={**payload, "now": "2026-12-14T12:00:00"},
        )

    assert response.status_code == 422
    assert analytics.calls == []


def test_openapi_lists_every_endpoint(open_api_client: Any) -> None:
    with open_api_client() as (client, _cache, _analytics):
        response = client.get("/openapi.json")

    assert response.status_code == 200
    paths = response.json()["paths"]
    assert set(EXPECTED_ROUTES) <= set(paths)
    for path, methods in EXPECTED_ROUTES.items():
        assert methods <= set(paths[path])


def test_docs_endpoint(open_api_client: Any) -> None:
    with open_api_client() as (client, _cache, _analytics):
        response = client.get("/docs")

    assert response.status_code == 200
    assert "swagger" in response.text.lower()


def test_health_ok(open_api_client: Any) -> None:
    cache = MemoryCache()
    with open_api_client(cache=cache) as (client, _cache, _analytics):
        response = client.get("/health")

    assert response.status_code == 200
    assert response.json() == {"status": "ok", "redis": "ok"}


def test_health_reports_unavailable_redis(open_api_client: Any) -> None:
    with open_api_client(cache=FailingCache()) as (client, _cache, _analytics):
        response = client.get("/health")

    assert response.status_code == 503
    assert response.json() == {"detail": "Redis is unavailable"}


def test_flights_landing_soon_calls_analytics(open_api_client: Any) -> None:
    from src.backend.analytics.services.flights_landing_soon import (
        FlightsLandingSoon,
    )

    analytics = StubAnalytics(result=[])
    with open_api_client(analytics=analytics) as (client, _cache, _analytics):
        response = client.post(
            "/analytics/flights-landing-soon",
            json={"minutes": 120},
        )

    assert response.status_code == 200
    assert response.json() == []
    assert len(analytics.calls) == 1
    assert isinstance(analytics.calls[0], FlightsLandingSoon)
    assert analytics.calls[0].cache_key.startswith(
        "analytics:flights-landing-soon:120:"
    )


@pytest.mark.parametrize(
    ("path", "payload"),
    [
        ("/analytics/flights-landed-by-hour", {}),
        ("/analytics/flights-landed-by-hour", {"days": 0}),
        ("/analytics/taxi-pickups-by-hour", {"days": 1, "now": "yesterday"}),
        ("/analytics/busiest-pickup-zones", {"hours": 1, "now": "soon"}),
        ("/analytics/flights-landing-soon", {"minutes": 60, "now": "not-a-time"}),
    ],
)
def test_dashboard_endpoints_validate_request_body(
    open_api_client: Any,
    path: str,
    payload: dict[str, Any],
) -> None:
    analytics = StubAnalytics()
    with open_api_client(analytics=analytics) as (client, _cache, _analytics):
        response = client.post(path, json=payload)

    assert response.status_code == 422
    assert analytics.calls == []


@pytest.mark.parametrize(
    ("path", "payload", "cache_key_prefix"),
    [
        (
            "/analytics/taxi-pickups-by-hour",
            {"days": 7, "zone": 132},
            "analytics:taxi-pickups-by-hour:7:",
        ),
        (
            "/analytics/busiest-pickup-zones",
            {"hours": 1},
            "analytics:busiest-pickup-zones:1h:",
        ),
        (
            "/analytics/flights-landed-by-hour",
            {"days": 7},
            "analytics:flights-landed-by-hour:7:",
        ),
        # `now` (the simulated time) sets the window the analytics look at.
        (
            "/analytics/taxi-pickups-by-hour",
            {"days": 7, "zone": 132, "now": "2023-01-05T10:30:00Z"},
            "analytics:taxi-pickups-by-hour:7:2023-01-05T10:zone=132",
        ),
        (
            "/analytics/busiest-pickup-zones",
            {"days": 3, "now": "2023-01-05T10:30:00Z"},
            "analytics:busiest-pickup-zones:3:2023-01-05T10",
        ),
        (
            "/analytics/flights-landing-soon",
            {"minutes": 60, "now": "2023-01-05T10:30:00+00:00"},
            "analytics:flights-landing-soon:60:2023-01-05T10:30",
        ),
        (
            "/analytics/flights-landed-by-hour",
            {"days": 7, "now": "2023-01-05T10:30:00Z"},
            "analytics:flights-landed-by-hour:7:2023-01-05T10",
        ),
    ],
)
def test_dashboard_endpoints_call_analytics(
    open_api_client: Any,
    path: str,
    payload: dict[str, Any],
    cache_key_prefix: str,
) -> None:
    result: list[Any] = []
    analytics = StubAnalytics(result=result)
    with open_api_client(analytics=analytics) as (client, _cache, _analytics):
        response = client.post(path, json=payload)

    assert response.status_code == 200
    assert response.json() == result
    assert len(analytics.calls) == 1
    assert analytics.calls[0].cache_key.startswith(cache_key_prefix)
