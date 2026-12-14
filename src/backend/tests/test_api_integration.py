from __future__ import annotations

from datetime import timedelta
from typing import Any, Callable

import pytest

from src.backend.analytics import AnalyticsExecutor
from src.backend.analytics.services import busiest_pickup_zones as busiest_module
from src.backend.analytics.services import hourly_rides as hourly_module
from src.backend.analytics.services import taxi_pickups_by_hour as taxi_by_hour_module
from src.backend.tests.conftest import (
    NOW,
    FrozenDateTime,
    MemoryCache,
    SparkSessionProvider,
    make_hbase_reader,
    taxi_frame,
    taxi_row,
)


SERVICE_MODULES = (
    taxi_by_hour_module,
    busiest_module,
    hourly_module,
)


def freeze_service_time(monkeypatch: pytest.MonkeyPatch) -> None:
    for module in SERVICE_MODULES:
        monkeypatch.setattr(module, "datetime", FrozenDateTime)


def test_taxi_pickups_by_hour_endpoint_end_to_end(
    spark: Any,
    monkeypatch: pytest.MonkeyPatch,
    open_api_client: Callable[..., Any],
) -> None:
    freeze_service_time(monkeypatch)
    rows = [
        taxi_row(NOW.replace(hour=0, minute=0, second=0), None),
        taxi_row(NOW.replace(hour=1, minute=15, second=0), None),
        taxi_row(NOW.replace(hour=1, minute=45, second=0), None),
        taxi_row(
            NOW.replace(hour=23, minute=30, second=0) + timedelta(days=2),
            None,
        ),
        taxi_row(
            NOW.replace(hour=23, minute=59, second=0) - timedelta(days=1),
            None,
        ),
        ("2026-12-14T01:30:00", None, None),
    ]
    calls: dict[str, int] = {}
    monkeypatch.setattr(
        taxi_by_hour_module,
        "read_hbase",
        make_hbase_reader(taxi_frame(spark, rows), calls),
    )
    cache = MemoryCache()
    analytics = AnalyticsExecutor(cache, SparkSessionProvider(spark))

    with open_api_client(analytics=analytics, cache=cache) as (client, _, _):
        first = client.get("/analytics/taxi-pickups-by-hour")
        second = client.get("/analytics/taxi-pickups-by-hour")

    assert first.status_code == 200
    payload = first.json()
    assert payload["monday"][0] == 1
    assert payload["monday"][1] == 2
    assert payload["wednesday"][23] == 1
    assert sum(sum(hours) for hours in payload.values()) == 4
    assert all(len(hours) == 24 for hours in payload.values())
    assert second.status_code == 200
    assert second.json() == payload
    assert calls["read_hbase"] == 1
    key = "analytics:taxi-pickups-by-hour:2026-12-14"
    assert key in cache.data
    assert cache.ttls[key] == 300


def test_busiest_pickup_zones_endpoint_end_to_end(
    spark: Any,
    monkeypatch: pytest.MonkeyPatch,
    open_api_client: Callable[..., Any],
) -> None:
    freeze_service_time(monkeypatch)
    window_start = NOW - timedelta(minutes=30)
    rows = [
        taxi_row(window_start, 4),
        taxi_row(window_start + timedelta(minutes=10), 4),
        taxi_row(window_start + timedelta(minutes=15), 3),
        taxi_row(window_start + timedelta(minutes=20), 2),
        taxi_row(window_start + timedelta(minutes=25), 33),
        taxi_row(window_start - timedelta(seconds=1), 4),
        taxi_row(NOW, 4),
    ]
    calls: dict[str, int] = {}
    monkeypatch.setattr(
        busiest_module,
        "read_hbase",
        make_hbase_reader(taxi_frame(spark, rows), calls),
    )
    cache = MemoryCache()
    analytics = AnalyticsExecutor(cache, SparkSessionProvider(spark))

    with open_api_client(analytics=analytics, cache=cache) as (client, _, _):
        first = client.get("/analytics/busiest-pickup-zones")
        second = client.get("/analytics/busiest-pickup-zones")

    assert first.status_code == 200
    assert first.json() == [
        {"zone": "Manhattan", "pickups": 2},
        {"zone": "Bronx", "pickups": 1},
        {"zone": "Brooklyn", "pickups": 1},
        {"zone": "Queens", "pickups": 1},
        {"zone": "Staten Island", "pickups": 0},
    ]
    assert second.status_code == 200
    assert second.json() == first.json()
    assert calls["read_hbase"] == 1
    assert cache.ttls["analytics:busiest-pickup-zones"] == 300


def test_hourly_rides_endpoint_for_every_borough(
    spark: Any,
    monkeypatch: pytest.MonkeyPatch,
    open_api_client: Callable[..., Any],
) -> None:
    freeze_service_time(monkeypatch)
    window_start = NOW - timedelta(days=30)
    inside = NOW - timedelta(days=15)
    rows: list[tuple[Any, ...]] = []
    # Manhattan: 360 inside + one on the inclusive start boundary.
    rows.extend(taxi_row(inside, 4) for _ in range(360))
    rows.append(taxi_row(window_start, 4))
    rows.append(taxi_row(NOW, 4))
    rows.append(taxi_row(window_start - timedelta(seconds=1), 4))
    rows.extend(taxi_row(inside, 33) for _ in range(720))
    rows.extend(taxi_row(inside, 2) for _ in range(144))
    rows.extend(taxi_row(inside, 5) for _ in range(4))
    # Zones outside NYC boroughs.
    rows.extend(taxi_row(inside, 1) for _ in range(100))
    rows.extend(taxi_row(inside, 999) for _ in range(100))
    calls: dict[str, int] = {}
    monkeypatch.setattr(
        hourly_module,
        "read_hbase",
        make_hbase_reader(taxi_frame(spark, rows), calls),
    )
    cache = MemoryCache()
    analytics = AnalyticsExecutor(cache, SparkSessionProvider(spark))

    expected = {
        "Manhattan": 0.5,
        "Brooklyn": 1.0,
        "Queens": 0.2,
        "Bronx": 0.0,
        "Staten Island": 0.01,
    }

    with open_api_client(analytics=analytics, cache=cache) as (client, _, _):
        for zone, count in expected.items():
            payload = zone if zone != "Manhattan" else "  manhattan "
            response = client.post(
                "/analytics/hourly-rides",
                json={"zone": payload},
            )
            assert response.status_code == 200, response.text
            assert response.json() == {"zone": zone, "count": count}

        # A different spelling of a cached borough must reuse the cache.
        response = client.post(
            "/analytics/hourly-rides",
            json={"zone": "MANHATTAN"},
        )
        assert response.status_code == 200
        assert response.json() == {"zone": "Manhattan", "count": 0.5}

        # Unknown boroughs must not reach the analytics service.
        response = client.post(
            "/analytics/hourly-rides",
            json={"zone": "Boston"},
        )
        assert response.status_code == 404

    assert calls["read_hbase"] == len(expected)
    for borough in expected:
        slug = borough.lower().replace(" ", "-")
        key = f"analytics:hourly-rides:{slug}"
        assert key in cache.data
        assert cache.ttls[key] == 300
