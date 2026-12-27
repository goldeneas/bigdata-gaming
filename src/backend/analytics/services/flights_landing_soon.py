"""POST /analytics/flights-landing-soon: flights about to land at JFK.

Reads the Kafka ``flights`` stream (live data) and the HBase ``flights`` table.
Kafka deletes messages after its retention time (7 days), so a replayed moment
is often only left in HBase, which gets every flight at takeoff too. Feeds the Home "next hour" line, the Taxi mode flights map and the
flight alert toast.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ..hbase import HBaseTable, read_hbase
from ..service import AnalyticsService
from ..streaming import (
    KafkaStream,
    collect_stream,
    epoch_millis,
    read_kafka_stream,
)
from ..time_utils import dt_to_utc


FLIGHTS = KafkaStream(
    topic="flights",
    schema_subject="flights-value",
    timestamp_columns=("first_seen_ts", "last_seen_ts"),
)

# The same records as the topic, written by the kafka2hbase-flights consumer.
# The row key is "<lastSeen UTC>|<icao24>".
FLIGHTS_TABLE = HBaseTable(
    name="flights",
    column_family="flights",
    columns={
        "icao24": "STRING",
        "callsign": "STRING",
        "dep_airport": "STRING",
        "arr_airport": "STRING",
        "first_seen_ts": "BIGINT",
        "last_seen_ts": "BIGINT",
        "first_seen_utc": "STRING",
        "last_seen_utc": "STRING",
        "dep_horiz_dist": "INT",
        "dep_vert_dist": "INT",
        "arr_horiz_dist": "INT",
        "arr_vert_dist": "INT",
        "dep_candidates": "INT",
        "arr_candidates": "INT",
    },
)


def flights_landing_between(
    frame: DataFrame,
    start: datetime,
    end: datetime,
    observed_at: Optional[datetime] = None,
) -> DataFrame:
    """Flights whose landing time (``last_seen_ts``) is in [start, end).

    When ``first_seen_ts`` exists, flights first seen after ``observed_at``
    are dropped too: at that moment they were not tracked yet, so the
    dashboard could not have known about them. This keeps replays of past
    data honest.
    """
    start = dt_to_utc(start)
    end = dt_to_utc(end)
    observed_at = dt_to_utc(
        observed_at if observed_at is not None else start
    )

    last_seen = epoch_millis(frame, "last_seen_ts")
    conditions = [
        last_seen.isNotNull(),
        last_seen >= F.lit(int(start.timestamp() * 1000)),
        last_seen < F.lit(int(end.timestamp() * 1000)),
    ]
    if "first_seen_ts" in frame.columns:
        first_seen = epoch_millis(frame, "first_seen_ts")
        conditions.append(
            first_seen.isNull()
            | (first_seen <= F.lit(int(observed_at.timestamp() * 1000)))
        )

    condition = conditions[0]
    for next_condition in conditions[1:]:
        condition = condition & next_condition
    return frame.where(condition)


class FlightsLandingSoon(AnalyticsService[list[dict[str, Any]]]):
    """Flights landing in the next ``minutes`` after ``now``, soonest first.

    Each record is the flight record as streamed, with times in epoch ms. A
    flight found in both Kafka and HBase (or sent twice) is returned once.
    """

    name = "flights-landing-soon"
    cache_ttl_seconds = 60

    def __init__(
        self,
        minutes: int,
        now: datetime,
    ) -> None:
        if minutes < 1:
            raise ValueError("minutes must be at least 1")

        self._minutes = minutes
        self._now = dt_to_utc(now)
        self._window_end = self._now + timedelta(minutes=minutes)

    @property
    def cache_key(self) -> str:
        # Uses the full ``now`` (not rounded to the hour): the window moves with
        # every request, so results are only shared for an identical ``now``.
        return (
            f"analytics:{self.name}:{self._minutes}:"
            f"{self._now.isoformat()}"
        )

    def compute(self, spark: SparkSession) -> list[dict[str, Any]]:
        stored = read_hbase(spark, FLIGHTS_TABLE, list(FLIGHTS_TABLE.columns))
        # Row keys have whole seconds: the range is rounded outwards here and
        # flights_landing_between applies the exact limits.
        stored = stored.where(
            (F.col("row_key") >= _row_key(self._now))
            & (F.col("row_key") < _row_key(self._window_end + timedelta(seconds=1)))
        ).drop("row_key")

        flights = [
            flight
            for frame in (stored, read_kafka_stream(spark, FLIGHTS))
            for flight in collect_stream(
                flights_landing_between(
                    frame, self._now, self._window_end, self._now
                )
            )
        ]
        unique = {
            (flight["icao24"], flight["last_seen_ts"]): flight
            for flight in flights
        }
        return _ordered(list(unique.values()))


def _row_key(when: datetime) -> str:
    return when.strftime("%Y-%m-%dT%H:%M:%S")


def _ordered(flights: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Sort by landing time, then icao24."""
    return sorted(
        flights,
        key=lambda flight: (
            flight.get("last_seen_ts") or 0,
            flight.get("icao24") or "",
        ),
    )
