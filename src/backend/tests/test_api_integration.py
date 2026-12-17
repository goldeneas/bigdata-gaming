from __future__ import annotations

from datetime import timedelta
from typing import Any, Callable

import pytest

from src.backend.analytics import AnalyticsExecutor
from src.backend.analytics.services import busiest_pickup_zones as busiest_module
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
        first = client.post(
            "/analytics/taxi-pickups-by-hour",
            json={"days": 7},
        )
        second = client.post(
            "/analytics/taxi-pickups-by-hour",
            json={"days": 7},
        )

    assert first.status_code == 200
    payload = first.json()
    assert len(payload) == 168
    assert payload[0]["datetime"] == "2026-12-07T12:59Z"
    assert payload[-1]["datetime"] == "2026-12-14T11:59Z"
    counts = {item["datetime"]: item["count"] for item in payload}
    assert counts["2026-12-13T23:59Z"] == 1
    assert counts["2026-12-14T00:59Z"] == 1
    assert counts["2026-12-14T01:59Z"] == 2
    assert sum(item["count"] for item in payload) == 4
    assert second.status_code == 200
    assert second.json() == payload
    assert calls["read_hbase"] == 1
    key = "analytics:taxi-pickups-by-hour:7:2026-12-14T12"
    assert key in cache.data
    assert cache.ttls[key] == 300


def test_busiest_pickup_zones_endpoint_end_to_end(
    spark: Any,
    monkeypatch: pytest.MonkeyPatch,
    open_api_client: Callable[..., Any],
) -> None:
    freeze_service_time(monkeypatch)
    window_start = NOW - timedelta(days=3)
    rows = [
        taxi_row(window_start, 4),
        taxi_row(window_start + timedelta(hours=1), 4),
        taxi_row(window_start + timedelta(hours=2), 3),
        taxi_row(window_start + timedelta(hours=3), 2),
        taxi_row(window_start + timedelta(hours=4), 33),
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
        first = client.post(
            "/analytics/busiest-pickup-zones",
            json={"days": 3},
        )
        second = client.post(
            "/analytics/busiest-pickup-zones",
            json={"days": 3},
        )

    assert first.status_code == 200
    payload = first.json()
    assert len(payload) == 262
    assert payload[0] == {
        "location_id": 4,
        "borough": "Manhattan",
        "zone": "Alphabet City",
        "pickups": 2,
    }
    by_zone = {
        (entry["borough"], entry["zone"]): entry["pickups"]
        for entry in payload
    }
    assert by_zone[("Bronx", "Allerton/Pelham Gardens")] == 1
    assert by_zone[("Brooklyn", "Brooklyn Heights")] == 1
    assert by_zone[("Queens", "Jamaica Bay")] == 1
    assert second.status_code == 200
    assert second.json() == first.json()
    assert calls["read_hbase"] == 1
    assert cache.ttls["analytics:busiest-pickup-zones:3:2026-12-14T12"] == 300
