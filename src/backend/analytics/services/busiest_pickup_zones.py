from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from pyspark.sql import SparkSession

from ..hbase import HBaseTable, read_hbase
from ..service import AnalyticsService
from ..zones import NYC_BOROUGHS, TAXI_ZONES


TIME_WINDOW = timedelta(minutes=30)

TAXIS = HBaseTable(
    name="taxis",
    column_family="taxis",
    columns={"pu_zone": "INT"},
)


class BusiestPickupZones(AnalyticsService[list[dict[str, Any]]]):
    name = "busiest-pickup-zones"
    cache_ttl_seconds = 300

    def __init__(
        self,
        now: Optional[datetime] = None,
        window: timedelta = TIME_WINDOW,
    ) -> None:
        if now is None:
            now = datetime.now(timezone.utc)
        elif now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)
        else:
            now = now.astimezone(timezone.utc)

        self._now = now
        self._start = now - window

    def compute(self, spark: SparkSession) -> list[dict[str, Any]]:
        rides = read_hbase(spark, TAXIS, ["pu_zone"])
        view = f"{self.name.replace('-', '_')}_source"
        rides.createOrReplaceTempView(view)

        rows = spark.sql(
            f"""
            SELECT pu_zone, COUNT(*) AS pickups
            FROM {view}
            WHERE row_key >= :window_start
              AND row_key < :window_end
              AND pu_zone IS NOT NULL
            GROUP BY pu_zone
            """,
            args={
                "window_start": self._start.strftime("%Y-%m-%dT%H:%M:%S"),
                "window_end": self._now.strftime("%Y-%m-%dT%H:%M:%S"),
            },
        ).collect()

        counts = {borough: 0 for borough in NYC_BOROUGHS}
        for row in rows:
            zone = TAXI_ZONES.get(row.pu_zone)
            if zone is not None and zone.borough in counts:
                counts[zone.borough] += int(row.pickups)

        ordered = sorted(
            counts.items(),
            key=lambda item: (-item[1], item[0]),
        )

        return [
            {"zone": borough, "pickups": pickups}
            for borough, pickups in ordered
        ]
