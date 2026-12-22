"""POST /analytics/taxi-pickups-by-hour: taxi pickups per completed UTC hour.

Reads the HBase ``taxis`` table (one row per trip). Used by the frontend's
Demand page (JFK, 5 weeks) and the Analytics overview and heat map.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from pyspark.sql import SparkSession

from ..hbase import HBaseTable, read_hbase
from ..service import AnalyticsService
from ..time_utils import dt_to_utc
from ..zones import TAXI_ZONES


TAXIS = HBaseTable(
    name="taxis",
    column_family="taxis",
    columns={"pickup_ts": "BIGINT", "pu_zone": "INT"},
)


class TaxiPickupsByHour(AnalyticsService[list[dict[str, Any]]]):
    """Pickups in each of the last ``days * 24`` completed UTC hours, city-wide
    or for one TLC ``zone``.

    Returns one ``{"datetime", "count"}`` entry per hour, oldest first, with
    zero-count hours included. ``datetime`` is the END of the hour
    ("2023-01-05T11:59Z" covers 11:00-11:59 UTC).
    """

    name = "taxi-pickups-by-hour"
    cache_ttl_seconds = 300

    def __init__(
        self,
        days: int,
        now: datetime,
        zone: Optional[int] = None,
    ) -> None:
        if days < 1:
            raise ValueError("days must be at least 1")
        if zone is not None and zone not in TAXI_ZONES:
            raise ValueError(f"unknown taxi zone {zone}")

        self._days = days
        self._zone = zone
        now = dt_to_utc(now)
        # Window = the completed UTC hours before ``now``: [start, end) with
        # end = start of the current hour, so the hour in progress is excluded.
        self._window_end = now.replace(minute=0, second=0, microsecond=0)
        self._window_start = self._window_end - timedelta(hours=days * 24)

    @property
    def cache_key(self) -> str:
        # Keyed by the window end hour, not the exact ``now``: every request
        # within the same hour shares one Redis entry.
        end = self._window_end.strftime("%Y-%m-%dT%H")
        key = f"analytics:{self.name}:{self._days}:{end}"
        return key if self._zone is None else f"{key}:zone={self._zone}"

    def compute(self, spark: SparkSession) -> list[dict[str, Any]]:
        # pu_zone is only read when filtering by zone.
        columns = ["pickup_ts"] if self._zone is None else ["pickup_ts", "pu_zone"]
        rides = read_hbase(spark, TAXIS, columns)
        view = f"{self.name.replace('-', '_')}_source"
        rides.createOrReplaceTempView(view)

        rows = spark.sql(
            f"""
            SELECT
                DATE_FORMAT(timestamp_millis(pickup_ts), 'yyyy-MM-dd HH') AS hour_key,
                COUNT(*) AS pickups
            FROM {view}
            WHERE row_key >= :window_start
              AND row_key < :window_end
              AND pickup_ts IS NOT NULL
              {"" if self._zone is None else "AND pu_zone = :zone"}
            GROUP BY 1
            """,
            args={
                "window_start": self._window_start.strftime("%Y-%m-%dT%H:%M:%S"),
                "window_end": self._window_end.strftime("%Y-%m-%dT%H:%M:%S"),
                **({} if self._zone is None else {"zone": self._zone}),
            },
        ).collect()

        # hour_key is the UTC hour start (Spark session time zone is UTC).
        counts: dict[datetime, int] = {}
        for row in rows:
            hour_start = datetime.strptime(row.hour_key, "%Y-%m-%d %H").replace(
                tzinfo=timezone.utc
            )
            counts[hour_start] = int(row.pickups)

        # Emit every hour of the window so the frontend gets a gap-free series.
        result = []
        for offset in range(self._days * 24):
            hour_start = self._window_start + timedelta(hours=offset)
            result.append(
                {
                    "datetime": (hour_start + timedelta(minutes=59)).strftime(
                        "%Y-%m-%dT%H:%MZ"
                    ),
                    "count": counts.get(hour_start, 0),
                }
            )
        return result
