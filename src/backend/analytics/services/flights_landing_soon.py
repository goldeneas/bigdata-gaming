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
    name = "flights-landing-soon"
    cache_ttl_seconds = 60

    def __init__(
        self,
        minutes: int,
        now: Optional[datetime] = None,
    ) -> None:
        if minutes < 1:
            raise ValueError("minutes must be at least 1")

        self._minutes = minutes
        self._now = dt_to_utc(now)
        self._window_end = self._now + timedelta(minutes=minutes)

    @property
    def cache_key(self) -> str:
        minute = self._now.strftime("%Y-%m-%dT%H:%M")
        return f"analytics:{self.name}:{self._minutes}:{minute}"

    def compute(self, spark: SparkSession) -> list[dict[str, Any]]:
        flights = flights_landing_between(
            read_kafka_stream(spark, FLIGHTS),
            self._now,
            self._window_end,
            self._now,
        )
        return _ordered(collect_stream(flights))


def _ordered(flights: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return sorted(
        (with_origin(flight) for flight in flights),
        key=lambda flight: (
            flight.get("last_seen_ts") or 0,
            flight.get("icao24") or "",
        ),
    )
