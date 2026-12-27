"""Tests for the flights-landing-soon window filter, cache key and validation."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

from src.backend.analytics.services import flights_landing_soon as flights_module
from src.backend.tests.conftest import NOW, epoch_millis, make_hbase_reader, row_key


FLIGHT_SCHEMA = (
    "icao24 STRING, callsign STRING, dep_airport STRING, arr_airport STRING, "
    "first_seen_ts BIGINT, last_seen_ts BIGINT"
)


def flight_row(
    icao24: str,
    first_seen: datetime | None,
    last_seen: datetime | None,
) -> tuple[Any, ...]:
    return (
        icao24,
        f"CALL{icao24}",
        "KLAX",
        "KJFK",
        None if first_seen is None else epoch_millis(first_seen),
        None if last_seen is None else epoch_millis(last_seen),
    )


def test_flights_landing_between_filters_next_hour(
    spark: Any,
) -> None:
    def at(minutes: int, seconds: int = 0) -> datetime:
        return NOW + timedelta(minutes=minutes, seconds=seconds)

    rows = [
        flight_row("soon", at(-30), at(10)),
        flight_row("start", at(-30), at(0)),
        flight_row("last-minute", at(-30), at(59, 59)),
        flight_row("end", at(-30), at(60)),
        flight_row("landed", at(-30), at(-1)),
        flight_row("missing-landing", at(-30), None),
        flight_row("not-seen-yet", at(5), at(30)),
        flight_row("missing-first-seen", None, at(20)),
    ]
    frame = spark.createDataFrame(rows, schema=FLIGHT_SCHEMA)

    result = flights_module.flights_landing_between(
        frame,
        NOW,
        NOW + timedelta(minutes=60),
        NOW,
    ).collect()

    assert {row.icao24 for row in result} == {
        "soon",
        "start",
        "last-minute",
        "missing-first-seen",
    }


@pytest.mark.parametrize("kafka_has_data", [True, False])
def test_flights_landing_soon_merges_hbase_and_kafka(
    spark: Any,
    monkeypatch: pytest.MonkeyPatch,
    kafka_has_data: bool,
) -> None:
    now = NOW + timedelta(milliseconds=500)

    def flight(icao24: str, minutes: int) -> tuple[Any, ...]:
        return flight_row(
            icao24, NOW - timedelta(hours=1), NOW + timedelta(minutes=minutes)
        )

    # "both" is in the two sources, "just-landed" shares a second with ``now``.
    stored = [flight("both", 20), flight("stored", 10), flight("just-landed", 0),
              flight("later", 90)]
    streamed = [flight("both", 20), flight("streamed", 5)] if kafka_has_data else []
    table = spark.createDataFrame(
        [(f"{row_key(NOW + timedelta(minutes=m))}|{r[0]}", *r)
         for m, r in zip((20, 10, 0, 90), stored)],
        schema="row_key STRING, " + FLIGHT_SCHEMA,
    )
    for name in flights_module.FLIGHTS_TABLE.columns:
        if name not in table.columns:
            table = table.selectExpr("*", f"NULL AS {name}")
    monkeypatch.setattr(flights_module, "read_hbase", make_hbase_reader(table))
    monkeypatch.setattr(
        flights_module,
        "read_kafka_stream",
        lambda *_: spark.createDataFrame(streamed, schema=FLIGHT_SCHEMA),
    )

    result = flights_module.FlightsLandingSoon(60, now).compute(spark)

    expected = ["streamed", "stored", "both"] if kafka_has_data else ["stored", "both"]
    assert [row["icao24"] for row in result] == expected
    assert all("row_key" not in row for row in result)


def test_flights_landing_soon_cache_key() -> None:
    service = flights_module.FlightsLandingSoon(minutes=120, now=NOW)

    assert service.cache_key == (
        "analytics:flights-landing-soon:120:2026-12-14T12:00:00+00:00"
    )


def test_flights_landing_soon_cache_key_preserves_full_timestamp() -> None:
    first = flights_module.FlightsLandingSoon(
        minutes=60,
        now=NOW.replace(second=10, microsecond=123456),
    )
    second = flights_module.FlightsLandingSoon(
        minutes=60,
        now=NOW.replace(second=50, microsecond=654321),
    )

    assert first.cache_key == (
        "analytics:flights-landing-soon:60:"
        "2026-12-14T12:00:10.123456+00:00"
    )
    assert second.cache_key == (
        "analytics:flights-landing-soon:60:"
        "2026-12-14T12:00:50.654321+00:00"
    )
    assert first.cache_key != second.cache_key


def test_flights_landing_soon_uses_utc_time() -> None:
    local = datetime(2026, 12, 14, 13, 0, tzinfo=timezone(timedelta(hours=1)))

    service = flights_module.FlightsLandingSoon(minutes=60, now=local)

    assert service._now == NOW
    assert service._window_end == NOW + timedelta(minutes=60)


def test_flights_landing_soon_rejects_nonpositive_minutes() -> None:
    with pytest.raises(ValueError):
        flights_module.FlightsLandingSoon(minutes=0, now=NOW)
