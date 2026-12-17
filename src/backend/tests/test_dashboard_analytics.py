"""Tests for the analytics added for the dashboard frontend: zone-filtered
pickups, last-hours zone counts, flight origin and landings per hour."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

import pytest

from src.backend.analytics import flights as flights_helpers
from src.backend.analytics.services import busiest_pickup_zones as busiest_module
from src.backend.analytics.services import flights_landed_by_hour as landed_module
from src.backend.analytics.services import flights_landing_soon as soon_module
from src.backend.analytics.services import taxi_pickups_by_hour as taxi_by_hour_module
from src.backend.tests.conftest import (
    NOW,
    epoch_millis,
    make_hbase_reader,
    row_key,
    taxi_frame,
    taxi_row,
)


JFK = 132
ALPHABET_CITY = 4
FLIGHT_SCHEMA = "row_key STRING, dep_airport STRING, last_seen_ts BIGINT"


def patch_reader(monkeypatch: pytest.MonkeyPatch, module: Any, frame: Any) -> None:
    monkeypatch.setattr(module, "read_hbase", make_hbase_reader(frame))


def flight_frame(spark: Any, rows: list[tuple[datetime, str | None]]) -> Any:
    return spark.createDataFrame(
        [
            (f"{row_key(when)}|abc{index}", airport, epoch_millis(when))
            for index, (when, airport) in enumerate(rows)
        ],
        schema=FLIGHT_SCHEMA,
    )


# taxi-pickups-by-hour with a zone


def test_taxi_pickups_by_hour_filters_one_zone(
    spark: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    last_hour = NOW - timedelta(minutes=30)
    rows = [
        taxi_row(last_hour, JFK),
        taxi_row(last_hour, JFK),
        taxi_row(last_hour, ALPHABET_CITY),
        taxi_row(last_hour, None),
    ]
    patch_reader(monkeypatch, taxi_by_hour_module, taxi_frame(spark, rows))

    result = taxi_by_hour_module.TaxiPickupsByHour(
        days=1, now=NOW, zone=JFK
    ).compute(spark)

    assert result[-1] == {"datetime": "2026-12-14T11:59Z", "count": 2}
    assert sum(item["count"] for item in result) == 2


def test_taxi_pickups_by_hour_cache_key_includes_zone() -> None:
    service = taxi_by_hour_module.TaxiPickupsByHour(days=7, now=NOW, zone=JFK)

    assert service.cache_key == "analytics:taxi-pickups-by-hour:7:2026-12-14T12:zone=132"


def test_taxi_pickups_by_hour_rejects_unknown_zone() -> None:
    with pytest.raises(ValueError):
        taxi_by_hour_module.TaxiPickupsByHour(days=1, now=NOW, zone=9999)


# busiest-pickup-zones with hours


def test_busiest_pickup_zones_counts_last_hours(
    spark: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = [
        taxi_row(NOW - timedelta(minutes=1), JFK),
        taxi_row(NOW - timedelta(minutes=59), JFK),
        taxi_row(NOW - timedelta(minutes=61), JFK),  # before the last hour
        taxi_row(NOW, JFK),  # current hour, not completed
    ]
    patch_reader(monkeypatch, busiest_module, taxi_frame(spark, rows))

    result = busiest_module.BusiestPickupZones(hours=1, now=NOW).compute(spark)

    assert result[0] == {
        "location_id": JFK,
        "borough": "Queens",
        "zone": "JFK Airport",
        "pickups": 2,
    }


def test_busiest_pickup_zones_cache_key_for_hours() -> None:
    service = busiest_module.BusiestPickupZones(hours=1, now=NOW)

    assert service.cache_key == "analytics:busiest-pickup-zones:1h:2026-12-14T12"


@pytest.mark.parametrize(
    "kwargs",
    [{}, {"days": 1, "hours": 1}, {"hours": 0}],
)
def test_busiest_pickup_zones_needs_exactly_one_window(kwargs: dict[str, int]) -> None:
    with pytest.raises(ValueError):
        busiest_module.BusiestPickupZones(now=NOW, **kwargs)


# flight origin


@pytest.mark.parametrize(
    ("airport", "international"),
    [
        ("KLAX", False),
        ("PHNL", False),
        ("PANC", False),
        ("EGLL", True),
        ("CYYZ", True),
        ("tjsj", True),
        (None, False),
        ("", False),
        ("  ", False),
    ],
)
def test_is_international(airport: str | None, international: bool) -> None:
    assert flights_helpers.is_international(airport) is international


def test_international_sql_matches_python(spark: Any) -> None:
    airports = ["KLAX", "PHNL", "EGLL", "CYYZ", "tjsj", None, "", "  "]
    frame = spark.createDataFrame([(a,) for a in airports], schema="dep STRING")
    rows = frame.selectExpr(
        "dep", f"{flights_helpers.international_sql('dep')} AS intl"
    ).collect()

    assert {row.dep: bool(row.intl) for row in rows} == {
        airport: flights_helpers.is_international(airport) for airport in airports
    }


def test_flights_landing_soon_adds_origin() -> None:
    flights = [
        {"icao24": "b", "dep_airport": "EGLL", "last_seen_ts": 2},
        {"icao24": "a", "dep_airport": "KLAX", "last_seen_ts": 1},
    ]

    result = soon_module._ordered(flights)

    assert [flight["icao24"] for flight in result] == ["a", "b"]
    assert result[0]["international"] is False
    assert result[1]["international"] is True
    assert "passengers_est" not in result[0]


# flights-landed-by-hour


def test_flights_landed_by_hour_counts_flights(
    spark: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    last_hour = NOW - timedelta(minutes=30)
    rows = [
        (last_hour, "EGLL"),
        (last_hour, "KLAX"),
        (last_hour, None),
        (NOW - timedelta(hours=5, minutes=10), "CYYZ"),
        (NOW, "EGLL"),  # current hour, not completed
        (NOW - timedelta(days=1, seconds=1), "EGLL"),  # before the window
    ]
    patch_reader(monkeypatch, landed_module, flight_frame(spark, rows))

    result = landed_module.FlightsLandedByHour(days=1, now=NOW).compute(spark)

    assert len(result) == 24
    assert result[-1] == {
        "datetime": "2026-12-14T11:59Z",
        "flights": 3,
        "international": 1,
        "domestic": 2,
    }
    by_hour = {entry["datetime"]: entry for entry in result}
    assert by_hour["2026-12-14T06:59Z"]["international"] == 1
    assert sum(entry["flights"] for entry in result) == 4


def test_flights_landed_by_hour_cache_key_and_validation() -> None:
    service = landed_module.FlightsLandedByHour(days=7, now=NOW)

    assert service.cache_key == "analytics:flights-landed-by-hour:7:2026-12-14T12"
    with pytest.raises(ValueError):
        landed_module.FlightsLandedByHour(days=0, now=NOW)
