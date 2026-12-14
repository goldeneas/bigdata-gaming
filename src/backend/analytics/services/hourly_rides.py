from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from pyspark.sql import SparkSession

from ..hbase import HBaseTable, read_hbase
from ..service import AnalyticsService
from ..zones import ZONE_IDS_BY_BOROUGH


TIME_WINDOW = timedelta(days=30)

TAXIS = HBaseTable(
    name="taxis",
    column_family="taxis",
    columns={"pu_zone": "INT"},
)


class HourlyRides(AnalyticsService[dict[str, Any]]):
    name = "hourly-rides"
    cache_ttl_seconds = 300

    def __init__(
        self,
        borough: str,
        now: Optional[datetime] = None,
        window: timedelta = TIME_WINDOW,
    ) -> None:
        if now is None:
            now = datetime.now(timezone.utc)
        elif now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)
        else:
            now = now.astimezone(timezone.utc)

        self._borough = borough
        self._window_end = now
        self._window_start = now - window
        self._window_hours = window.total_seconds() / 3600

    @property
    def cache_key(self) -> str:
        borough = self._borough.lower().replace(" ", "-")
        return f"analytics:{self.name}:{borough}"

    def compute(self, spark: SparkSession) -> dict[str, Any]:
        rides = read_hbase(spark, TAXIS, ["pu_zone"])
        view = f"{self.name.replace('-', '_')}_source"
        rides.createOrReplaceTempView(view)

        zone_ids = ", ".join(
            str(zone_id) for zone_id in ZONE_IDS_BY_BOROUGH[self._borough]
        )

        rows = spark.sql(
            f"""
            SELECT COUNT(*) AS rides
            FROM {view}
            WHERE row_key >= :window_start
              AND row_key < :window_end
              AND pu_zone IN ({zone_ids})
            """,
            args={
                "window_start": self._window_start.strftime("%Y-%m-%dT%H:%M:%S"),
                "window_end": self._window_end.strftime("%Y-%m-%dT%H:%M:%S"),
            },
        ).collect()

        rides_count = int(rows[0].rides)
        return {
            "zone": self._borough,
            "count": round(rides_count / self._window_hours, 2),
        }
