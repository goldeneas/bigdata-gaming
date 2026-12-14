from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Optional

from pyspark.sql import SparkSession

from ..hbase import HBaseTable, read_hbase
from ..service import AnalyticsService


DAYS = (
    "monday",
    "tuesday",
    "wednesday",
    "thursday",
    "friday",
    "saturday",
    "sunday",
)

SPARK_DAYS = {
    1: "sunday",
    2: "monday",
    3: "tuesday",
    4: "wednesday",
    5: "thursday",
    6: "friday",
    7: "saturday",
}

TAXIS = HBaseTable(
    name="taxis",
    column_family="taxis",
    columns={"pickup_ts": "BIGINT"},
)


def week_start(now: datetime) -> datetime:
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    utc_now = now.astimezone(timezone.utc)
    monday = utc_now.date() - timedelta(days=utc_now.weekday())
    return datetime(monday.year, monday.month, monday.day, tzinfo=timezone.utc)


class TaxiPickupsByHour(AnalyticsService[dict[str, list[int]]]):
    name = "taxi-pickups-by-hour"
    cache_ttl_seconds = 300

    def __init__(self, now: Optional[datetime] = None) -> None:
        self._week_start = week_start(now or datetime.now(timezone.utc))
        self._week_end = self._week_start + timedelta(days=7)

    @property
    def cache_key(self) -> str:
        return f"analytics:{self.name}:{self._week_start.date().isoformat()}"

    def compute(self, spark: SparkSession) -> dict[str, list[int]]:
        rides = read_hbase(spark, TAXIS, ["pickup_ts"])
        view = f"{self.name.replace('-', '_')}_source"
        rides.createOrReplaceTempView(view)

        rows = spark.sql(
            f"""
            SELECT
                DAYOFWEEK(timestamp_millis(pickup_ts)) AS day_of_week,
                HOUR(timestamp_millis(pickup_ts)) AS pickup_hour,
                COUNT(*) AS pickups
            FROM {view}
            WHERE row_key >= :week_start
              AND row_key < :week_end
              AND pickup_ts IS NOT NULL
            GROUP BY 1, 2
            """,
            args={
                "week_start": self._week_start.strftime("%Y-%m-%dT%H:%M:%S"),
                "week_end": self._week_end.strftime("%Y-%m-%dT%H:%M:%S"),
            },
        ).collect()

        pickups = {day: [0] * 24 for day in DAYS}
        for row in rows:
            pickups[SPARK_DAYS[row.day_of_week]][row.pickup_hour] = int(row.pickups)

        return pickups
