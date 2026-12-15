from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from pyspark.sql import SparkSession

from ..hbase import HBaseTable, read_hbase
from ..service import AnalyticsService
from ..time_utils import dt_to_utc
from ..zones import NYC_BOROUGHS, TAXI_ZONES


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
        days: int,
        now: Optional[datetime] = None,
    ) -> None:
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
                "window_start": self._window_start.strftime("%Y-%m-%dT%H:%M:%S"),
                "window_end": self._window_end.strftime("%Y-%m-%dT%H:%M:%S"),
            },
        ).collect()

        nyc_boroughs = set(NYC_BOROUGHS)
        counts = {
            zone_id: 0
            for zone_id, zone in TAXI_ZONES.items()
            if zone.borough in nyc_boroughs
        }
        for row in rows:
            zone = TAXI_ZONES.get(row.pu_zone)
            if zone is not None and zone.borough in nyc_boroughs:
                counts[row.pu_zone] = int(row.pickups)

        ordered = sorted(
            counts.items(),
            key=lambda item: (
                -item[1],
                TAXI_ZONES[item[0]].zone.lower(),
                TAXI_ZONES[item[0]].borough,
                item[0],
            ),
        )

        return [
            {
                "borough": TAXI_ZONES[zone_id].borough,
                "zone": TAXI_ZONES[zone_id].zone,
                "pickups": pickups,
            }
            for zone_id, pickups in ordered
        ]
