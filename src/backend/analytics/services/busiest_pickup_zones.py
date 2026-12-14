from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from pyspark.sql import SparkSession

from ..hbase import HBaseTable, read_hbase
from ..service import AnalyticsService
from ..zones import TAXI_ZONES


EXCLUDED_ZONE_IDS = {1, 264, 265}
TIME_WINDOW = timedelta(minutes=30)

TAXIS = HBaseTable(
    name="taxis",
    column_family="taxis",
    columns={"pu_zone": "INT"},
)


class BusiestPickupZones(AnalyticsService[dict[str, list[dict[str, Any]]]]):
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

    def compute(self, spark: SparkSession) -> dict[str, list[dict[str, Any]]]:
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
              AND pu_zone NOT IN (1, 264, 265)
            GROUP BY pu_zone
            """,
            args={
                "window_start": self._start.strftime("%Y-%m-%dT%H:%M:%S"),
                "window_end": self._now.strftime("%Y-%m-%dT%H:%M:%S"),
            },
        ).collect()

        counts = {
            zone_id: 0
            for zone_id in TAXI_ZONES
            if zone_id not in EXCLUDED_ZONE_IDS
        }
        for row in rows:
            if row.pu_zone in counts:
                counts[row.pu_zone] = int(row.pickups)

        ordered = sorted(
            counts.items(),
            key=lambda item: (
                -item[1],
                TAXI_ZONES[item[0]].zone.lower(),
                item[0],
            ),
        )

        return {
            "zones": [
                {"zone": TAXI_ZONES[zone_id].zone, "pickups": pickups}
                for zone_id, pickups in ordered
            ]
        }
