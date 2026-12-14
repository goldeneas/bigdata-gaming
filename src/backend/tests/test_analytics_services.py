from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

from src.backend.analytics.services import busiest_pickup_zones as busiest_module
from src.backend.analytics.services import hourly_rides as hourly_module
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


def test_taxi_pickups_by_hour_groups_current_utc_week(
    spark: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = [
        taxi_row(datetime(2026, 12, 14, 0, 0, tzinfo=timezone.utc), None),
        taxi_row(datetime(2026, 12, 14, 1, 15, tzinfo=timezone.utc), None),
        taxi_row(datetime(2026, 12, 14, 1, 45, tzinfo=timezone.utc), None),
        taxi_row(datetime(2026, 12, 16, 23, 30, tzinfo=timezone.utc), None),
        # Before the current week.
        taxi_row(datetime(2026, 12, 13, 23, 59, tzinfo=timezone.utc), None),
        # Exactly the exclusive end of the week.
        taxi_row(datetime(2026, 12, 21, 0, 0, tzinfo=timezone.utc), None),
    ]
    patch_reader(monkeypatch, taxi_by_hour_module, taxi_frame(spark, rows))

    result = taxi_by_hour_module.TaxiPickupsByHour(now=NOW).compute(spark)

    assert set(result) == set(taxi_by_hour_module.DAYS)
    assert all(len(hours) == 24 for hours in result.values())
    assert result["monday"][0] == 1
    assert result["monday"][1] == 2
    assert result["wednesday"][23] == 1
    assert sum(sum(hours) for hours in result.values()) == 4
    assert all(
        result[day][hour] == 0
        for day in taxi_by_hour_module.DAYS
        for hour in range(24)
        if (day, hour) not in {("monday", 0), ("monday", 1), ("wednesday", 23)}
    )


def test_week_start_uses_utc_monday() -> None:
    week_start = taxi_by_hour_module.week_start

    assert week_start(
        datetime(2026, 12, 16, 23, 59, tzinfo=timezone.utc)
    ) == datetime(2026, 12, 14, tzinfo=timezone.utc)
    assert week_start(
        datetime(2026, 12, 14, 1, 0, tzinfo=timezone(timedelta(hours=2)))
    ) == datetime(2026, 12, 7, tzinfo=timezone.utc)
    assert week_start(
        datetime(2026, 12, 14, 0, 0)
    ) == datetime(2026, 12, 14, tzinfo=timezone.utc)


def test_taxi_pickups_by_hour_cache_key_includes_week() -> None:
    service = taxi_by_hour_module.TaxiPickupsByHour(
        now=datetime(2026, 12, 17, 23, 59, tzinfo=timezone.utc)
    )

    assert service.cache_key == "analytics:taxi-pickups-by-hour:2026-12-14"


def test_taxi_pickups_by_hour_ignores_missing_pickup_timestamps(
    spark: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = [
        taxi_row(datetime(2026, 12, 14, 1, 15, tzinfo=timezone.utc), None),
        ("2026-12-14T01:30:00", None, None),
    ]
    patch_reader(monkeypatch, taxi_by_hour_module, taxi_frame(spark, rows))

    result = taxi_by_hour_module.TaxiPickupsByHour(now=NOW).compute(spark)

    assert result["monday"][1] == 1
    assert sum(sum(hours) for hours in result.values()) == 1


def test_busiest_pickup_zones_aggregates_boroughs_in_window(
    spark: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def at(hour: int, minute: int, second: int = 0) -> datetime:
        return datetime(
            2026, 12, 14, hour, minute, second, tzinfo=timezone.utc
        )

    rows = [
        # Window is [11:30, 12:00).
        taxi_row(at(11, 30), 4),  # Manhattan, start boundary
        taxi_row(at(11, 45), 100),  # Manhattan
        taxi_row(at(11, 59, 59), 4),  # Manhattan
        taxi_row(at(11, 40), 33),  # Brooklyn
        taxi_row(at(11, 50), 3),  # Bronx
        taxi_row(at(11, 35), 2),  # Queens
        taxi_row(at(11, 36), 2),  # Queens
        # Zones that are not part of an NYC borough are ignored.
        taxi_row(at(11, 40), 1),  # EWR
        taxi_row(at(11, 40), 999),  # Unknown id
        taxi_row(at(11, 40), None),  # Missing zone
        # Outside the window.
        taxi_row(at(11, 29, 59), 4),
        taxi_row(at(12, 0), 4),
        taxi_row(at(10, 0), 100),
    ]
    patch_reader(monkeypatch, busiest_module, taxi_frame(spark, rows))

    result = busiest_module.BusiestPickupZones(now=NOW).compute(spark)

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

    result = busiest_module.BusiestPickupZones(now=NOW).compute(spark)

    assert result == [
        {"zone": "Bronx", "pickups": 0},
        {"zone": "Brooklyn", "pickups": 0},
        {"zone": "Manhattan", "pickups": 0},
        {"zone": "Queens", "pickups": 0},
        {"zone": "Staten Island", "pickups": 0},
    ]


def test_hourly_rides_counts_borough_zone_ids_in_window(
    spark: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    window = timedelta(hours=24)
    start = NOW - window
    rows: list[tuple[Any, ...]] = []
    rows.extend(taxi_row(NOW - timedelta(hours=1), 4) for _ in range(23))
    rows.append(taxi_row(start, 4))
    rows.append(taxi_row(NOW, 4))  # Exclusive end.
    rows.append(taxi_row(start - timedelta(seconds=1), 4))
    rows.extend(taxi_row(NOW - timedelta(hours=2), 33) for _ in range(5))
    rows.extend(taxi_row(NOW - timedelta(hours=3), 1) for _ in range(2))
    rows.extend(taxi_row(NOW - timedelta(hours=3), 999) for _ in range(10))
    patch_reader(monkeypatch, hourly_module, taxi_frame(spark, rows))

    manhattan = hourly_module.HourlyRides(
        "Manhattan", now=NOW, window=window
    ).compute(spark)
    brooklyn = hourly_module.HourlyRides(
        "Brooklyn", now=NOW, window=window
    ).compute(spark)
    bronx = hourly_module.HourlyRides(
        "Bronx", now=NOW, window=window
    ).compute(spark)

    assert manhattan == {"zone": "Manhattan", "count": 1.0}
    assert brooklyn == {"zone": "Brooklyn", "count": 0.21}
    assert bronx == {"zone": "Bronx", "count": 0.0}


@pytest.mark.parametrize(
    ("borough", "cache_key"),
    [
        ("Manhattan", "analytics:hourly-rides:manhattan"),
        ("Staten Island", "analytics:hourly-rides:staten-island"),
    ],
)
def test_hourly_rides_cache_key(borough: str, cache_key: str) -> None:
    assert hourly_module.HourlyRides(borough).cache_key == cache_key
