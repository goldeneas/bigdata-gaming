"""POST /analytics/flights-landing-soon: flights about to land at JFK.

The only service that reads the Kafka ``flights`` stream (live data) instead
of HBase. Feeds the Home "next hour" line, the Taxi mode flights map and the
flight alert toast.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ..flights import with_origin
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

    Each record is the Kafka flight record (times in epoch ms) plus an
    ``international`` flag.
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
        flights = flights_landing_between(
            read_kafka_stream(spark, FLIGHTS),
            self._now,
            self._window_end,
            self._now,
        )
        return _ordered(collect_stream(flights))


def _ordered(flights: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Add the origin flag and sort by landing time, then icao24."""
    return sorted(
        (with_origin(flight) for flight in flights),
        key=lambda flight: (
            flight.get("last_seen_ts") or 0,
            flight.get("icao24") or "",
        ),
    )
