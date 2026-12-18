"""POST /analytics/busiest-pickup-zones: taxi pickups per NYC zone.

Reads the HBase ``taxis`` table. Feeds the zone maps: Taxi mode map ("Live" =
last hour, "Past" = last 7 days) and the Analytics pickups map (chosen period).
"""

from __future__ import annotations

from datetime import datetime, timedelta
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
    """Pickups per zone over the last `days` days or the last `hours` hours
    (exactly one of them), counted in completed UTC hours.

    Returns all 262 zones inside the five boroughs, zero-count zones
    included, busiest first (ties by zone name), as
    ``{"location_id", "borough", "zone", "pickups"}``.
    """

    name = "busiest-pickup-zones"
    cache_ttl_seconds = 300

    def __init__(
        self,
        days: Optional[int] = None,
        hours: Optional[int] = None,
        *,
        now: datetime,
    ) -> None:
        if (days is None) == (hours is None):
            raise ValueError("give exactly one of days or hours")
        if days is not None and days < 1:
            raise ValueError("days must be at least 1")
        if hours is not None and hours < 1:
            raise ValueError("hours must be at least 1")

        self._days = days
        self._hours = hours
        if hours is not None:
            window_hours = hours
        else:
            assert days is not None
            window_hours = days * 24
        now = dt_to_utc(now)
        # Window = the completed UTC hours before ``now``: [start, end) with
        # end = start of the current hour, so the hour in progress is excluded.
        self._window_end = now.replace(minute=0, second=0, microsecond=0)
        self._window_start = self._window_end - timedelta(hours=window_hours)

    @property
    def cache_key(self) -> str:
        # "<days>" or "<hours>h", plus the window end hour (shared within an hour).
        end = self._window_end.strftime("%Y-%m-%dT%H")
        span = f"{self._days}" if self._days is not None else f"{self._hours}h"
        return f"analytics:{self.name}:{span}:{end}"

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

        # Start from every NYC zone at 0 so empty zones still appear on the map;
        # pickups in EWR/unknown zones are dropped.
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
                "location_id": zone_id,
                "borough": TAXI_ZONES[zone_id].borough,
                "zone": TAXI_ZONES[zone_id].zone,
                "pickups": pickups,
            }
            for zone_id, pickups in ordered
        ]
