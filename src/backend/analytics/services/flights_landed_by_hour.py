from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from pyspark.sql import SparkSession

from ..flights import FLIGHTS_TABLE, international_sql
from ..hbase import read_hbase
from ..service import AnalyticsService
from ..time_utils import dt_to_utc


class FlightsLandedByHour(AnalyticsService[list[dict[str, Any]]]):
    """Flights that landed at JFK in each of the last `days × 24` completed UTC
    hours, split into international and domestic flights."""

    name = "flights-landed-by-hour"
    cache_ttl_seconds = 300

    def __init__(self, days: int, now: Optional[datetime] = None) -> None:
        if days < 1:
            raise ValueError("days must be at least 1")

        self._days = days
        now = dt_to_utc(now or datetime.now(timezone.utc))
        self._window_end = now.replace(minute=0, second=0, microsecond=0)
        self._window_start = self._window_end - timedelta(hours=days * 24)

    @property
    def cache_key(self) -> str:
        end = self._window_end.strftime("%Y-%m-%dT%H")
        return f"analytics:{self.name}:{self._days}:{end}"

    def compute(self, spark: SparkSession) -> list[dict[str, Any]]:
        flights = read_hbase(spark, FLIGHTS_TABLE, ["dep_airport", "last_seen_ts"])
        view = f"{self.name.replace('-', '_')}_source"
        flights.createOrReplaceTempView(view)

        rows = spark.sql(
            f"""
            SELECT
                DATE_FORMAT(timestamp_millis(last_seen_ts), 'yyyy-MM-dd HH') AS hour_key,
                COUNT(*) AS flights,
                SUM(CASE WHEN {international_sql('dep_airport')} THEN 1 ELSE 0 END)
                    AS international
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

        per_hour: dict[datetime, tuple[int, int]] = {}
        for row in rows:
            hour_start = datetime.strptime(row.hour_key, "%Y-%m-%d %H").replace(
                tzinfo=timezone.utc
            )
            per_hour[hour_start] = (int(row.flights), int(row.international))

        result = []
        for offset in range(self._days * 24):
            hour_start = self._window_start + timedelta(hours=offset)
            flights_count, international = per_hour.get(hour_start, (0, 0))
            result.append(
                {
                    "datetime": (hour_start + timedelta(minutes=59)).strftime(
                        "%Y-%m-%dT%H:%MZ"
                    ),
                    "flights": flights_count,
                    "international": international,
                    "domestic": flights_count - international,
                }
            )
        return result
