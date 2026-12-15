from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

from src.backend.analytics.services import busiest_pickup_zones as busiest_module
from src.backend.analytics.services import taxi_pickups_by_hour as taxi_by_hour_module
from src.backend.tests.conftest import (
    NOW,
    make_hbase_reader,
    taxi_frame,
    taxi_row,
)


def patch_reader(
    monkeypatch: pytest.MonkeyPatch,
    module: Any,
    frame: Any,
    calls: dict[str, int] | None = None,
) -> None:
    monkeypatch.setattr(
        module,
        "read_hbase",
        make_hbase_reader(frame, calls),
    )


def test_taxi_pickups_by_hour_groups_last_completed_hours(
    spark: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    window_start = NOW - timedelta(hours=24)
    rows = [
        taxi_row(window_start, None),
        taxi_row(window_start + timedelta(hours=23, minutes=15), None),
        taxi_row(window_start + timedelta(hours=23, minutes=45), None),
        taxi_row(NOW - timedelta(seconds=1), None),
        taxi_row(window_start - timedelta(seconds=1), None),
        taxi_row(NOW, None),
        ("2026-12-14T01:30:00", None, None),
    ]
    patch_reader(monkeypatch, taxi_by_hour_module, taxi_frame(spark, rows))

    result = taxi_by_hour_module.TaxiPickupsByHour(
        days=1, now=NOW
    ).compute(spark)

    assert len(result) == 24
    assert result[0] == {"datetime": "2026-12-13T12:59Z", "count": 1}
    assert result[-1] == {"datetime": "2026-12-14T11:59Z", "count": 3}
    assert sum(item["count"] for item in result) == 4


def test_taxi_pickups_by_hour_cache_key_includes_days_and_hour() -> None:
    service = taxi_by_hour_module.TaxiPickupsByHour(
        days=7,
        now=datetime(2026, 12, 17, 23, 59, tzinfo=timezone.utc),
    )

    assert service.cache_key == "analytics:taxi-pickups-by-hour:7:2026-12-17T23"


def test_taxi_pickups_by_hour_ignores_missing_pickup_timestamps(
    spark: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = [
        taxi_row(NOW - timedelta(hours=1), None),
        ("2026-12-14T11:30:00", None, None),
    ]
    patch_reader(monkeypatch, taxi_by_hour_module, taxi_frame(spark, rows))

    result = taxi_by_hour_module.TaxiPickupsByHour(
        days=1, now=NOW
    ).compute(spark)

    assert result[-1] == {"datetime": "2026-12-14T11:59Z", "count": 1}
    assert sum(item["count"] for item in result) == 1


def test_taxi_pickups_by_hour_rejects_nonpositive_days() -> None:
    with pytest.raises(ValueError):
        taxi_by_hour_module.TaxiPickupsByHour(days=0, now=NOW)


def test_busiest_pickup_zones_aggregates_boroughs_in_window(
    spark: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    window_start = NOW - timedelta(days=1)
    rows = [
        taxi_row(window_start, 4),  # Manhattan, start boundary
        taxi_row(NOW - timedelta(minutes=30), 100),  # Manhattan
        taxi_row(NOW - timedelta(seconds=1), 4),  # Manhattan
        taxi_row(NOW - timedelta(hours=1), 33),  # Brooklyn
        taxi_row(NOW - timedelta(hours=2), 3),  # Bronx
        taxi_row(NOW - timedelta(hours=3), 2),  # Queens
        taxi_row(NOW - timedelta(hours=4), 2),  # Queens
        # Zones that are not part of an NYC borough are ignored.
        taxi_row(NOW - timedelta(hours=5), 1),  # EWR
        taxi_row(NOW - timedelta(hours=6), 999),  # Unknown id
        taxi_row(NOW - timedelta(hours=7), None),  # Missing zone
        # Outside the window.
        taxi_row(window_start - timedelta(seconds=1), 4),
        taxi_row(NOW, 4),
        taxi_row(NOW - timedelta(hours=25), 100),
    ]
    patch_reader(monkeypatch, busiest_module, taxi_frame(spark, rows))

    result = busiest_module.BusiestPickupZones(
        days=1, now=NOW
    ).compute(spark)

    assert result == [
        {"zone": "Manhattan", "pickups": 3},
        {"zone": "Queens", "pickups": 2},
        {"zone": "Bronx", "pickups": 1},
        {"zone": "Brooklyn", "pickups": 1},
        {"zone": "Staten Island", "pickups": 0},
    ]


def test_busiest_pickup_zones_returns_empty_boroughs(
    spark: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    patch_reader(monkeypatch, busiest_module, taxi_frame(spark, []))

    result = busiest_module.BusiestPickupZones(
        days=1, now=NOW
    ).compute(spark)

    assert result == [
        {"zone": "Bronx", "pickups": 0},
        {"zone": "Brooklyn", "pickups": 0},
        {"zone": "Manhattan", "pickups": 0},
        {"zone": "Queens", "pickups": 0},
        {"zone": "Staten Island", "pickups": 0},
    ]


def test_busiest_pickup_zones_cache_key_includes_days_and_hour() -> None:
    service = busiest_module.BusiestPickupZones(
        days=3,
        now=datetime(2026, 12, 17, 23, 59, tzinfo=timezone.utc),
    )

    assert service.cache_key == "analytics:busiest-pickup-zones:3:2026-12-17T23"


def test_busiest_pickup_zones_rejects_nonpositive_days() -> None:
    with pytest.raises(ValueError):
        busiest_module.BusiestPickupZones(days=0, now=NOW)
