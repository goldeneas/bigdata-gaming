"""POST /analytics/flights-landed-by-hour: JFK landings per completed UTC hour.

Reads the HBase ``flights`` table (history written by the kafka2hbase-flights
consumer). It is the flight counterpart of taxi-pickups-by-hour: the frontend's
Analytics overview shows both hourly series side by side and estimates how
long after the landings the JFK pickups follow.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

from pyspark.sql import SparkSession

from ..hbase import HBaseTable, read_hbase
from ..service import AnalyticsService
from ..time_utils import dt_to_utc


# Written by the kafka2hbase-flights consumer: table and column family are named
# after the topic, the row key is "<lastSeen UTC>|<icao24>" (the Kafka key).
FLIGHTS_TABLE = HBaseTable(
    name="flights",
    column_family="flights",
    columns={"last_seen_ts": "BIGINT"},
)


class FlightsLandedByHour(AnalyticsService[list[dict[str, Any]]]):
    """Flights that landed at JFK in each of the last `days × 24` completed UTC
    hours.

    A flight's landing time is its ``last_seen_ts`` (epoch ms). Entries are
    ``{"datetime", "flights"}``, oldest first,
    zero hours included, with ``datetime`` = END of the hour as in
    taxi-pickups-by-hour.
    """

    name = "flights-landed-by-hour"
    cache_ttl_seconds = 300

    def __init__(self, days: int, now: datetime) -> None:
        if days < 1:
            raise ValueError("days must be at least 1")

        self._days = days
        now = dt_to_utc(now)
        # Window = the completed UTC hours before ``now``: [start, end) with
        # end = start of the current hour, so the hour in progress is excluded.
        self._window_end = now.replace(minute=0, second=0, microsecond=0)
        self._window_start = self._window_end - timedelta(hours=days * 24)

    @property
    def cache_key(self) -> str:
        end = self._window_end.strftime("%Y-%m-%dT%H")
        return f"analytics:{self.name}:{self._days}:{end}"

    def compute(self, spark: SparkSession) -> list[dict[str, Any]]:
        flights = read_hbase(spark, FLIGHTS_TABLE, ["last_seen_ts"])
        view = f"{self.name.replace('-', '_')}_source"
        flights.createOrReplaceTempView(view)

        rows = spark.sql(
            f"""
            SELECT
                DATE_FORMAT(timestamp_millis(last_seen_ts), 'yyyy-MM-dd HH') AS hour_key,
                COUNT(*) AS flights
            FROM {view}
            WHERE row_key >= :window_start
              AND row_key < :window_end
              AND last_seen_ts IS NOT NULL
            GROUP BY 1
            """,
            args={
                "window_start": self._window_start.strftime("%Y-%m-%dT%H:%M:%S"),
                "window_end": self._window_end.strftime("%Y-%m-%dT%H:%M:%S"),
            },
        ).collect()

        per_hour: dict[datetime, int] = {}
        for row in rows:
            hour_start = datetime.strptime(row.hour_key, "%Y-%m-%d %H").replace(
                tzinfo=timezone.utc
            )
            per_hour[hour_start] = int(row.flights)

        result = []
        for offset in range(self._days * 24):
            hour_start = self._window_start + timedelta(hours=offset)
            result.append(
                {
                    "datetime": (hour_start + timedelta(minutes=59)).strftime(
                        "%Y-%m-%dT%H:%MZ"
                    ),
                    "flights": per_hour.get(hour_start, 0),
                }
            )
        return result
