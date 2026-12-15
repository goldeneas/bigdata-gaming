from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from pyspark.sql import SparkSession

from ..hbase import HBaseTable, read_hbase
from ..service import AnalyticsService
from ..time_utils import dt_to_utc


TAXIS = HBaseTable(
    name="taxis",
    column_family="taxis",
    columns={"pickup_ts": "BIGINT"},
)


class TaxiPickupsByHour(AnalyticsService[list[dict[str, Any]]]):
    name = "taxi-pickups-by-hour"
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
        rides = read_hbase(spark, TAXIS, ["pickup_ts"])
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
            GROUP BY 1
            """,
            args={
                "window_start": self._window_start.strftime("%Y-%m-%dT%H:%M:%S"),
                "window_end": self._window_end.strftime("%Y-%m-%dT%H:%M:%S"),
            },
        ).collect()

        counts: dict[datetime, int] = {}
        for row in rows:
            hour_start = datetime.strptime(row.hour_key, "%Y-%m-%d %H").replace(
                tzinfo=timezone.utc
            )
            counts[hour_start] = int(row.pickups)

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
