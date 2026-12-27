from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ..demand_model import get_demand_model
from ..hbase import HBaseTable, read_hbase
from ..service import AnalyticsService
from ..time_utils import dt_to_utc
from ..zones import NYC_BOROUGHS, TAXI_ZONES



TAXIS = HBaseTable(
    name="taxis",
    column_family="taxis",
    columns={"pu_zone": "INT", "pickup_ts": "BIGINT"},
)


def _row_key(t: datetime) -> str:
    return t.strftime("%Y-%m-%dT%H:%M:%S")


def _millis(t: datetime) -> int:
    return int(t.timestamp() * 1000)


class PredictedDemand(AnalyticsService[List[Dict[str, Any]]]):  
    """Predicted pickups per zone for the hour that has just started,
    from the hour before it (lag_1h) and the same hour the day before (lag_24h)."""

    name = "predicted-demand"
    cache_ttl_seconds = 300

    def __init__(self, now: Optional[datetime] = None) -> None:
        now = dt_to_utc(now or datetime.now(timezone.utc))
        self._target = now.replace(minute=0, second=0, microsecond=0)

    @property
    def cache_key(self) -> str:
        hour = self._target.strftime("%Y-%m-%dT%H")
        return f"analytics:{self.name}:{get_demand_model().name}:{hour}"

    def compute(self, spark: SparkSession) -> list[dict[str, Any]]:
        target = self._target
        start = target - timedelta(hours=24)

        rides = read_hbase(spark, TAXIS, ["pu_zone", "pickup_ts"])
        lags = (
            rides
            .where((F.col("row_key") >= _row_key(start)) & (F.col("row_key") < _row_key(target)))
            .where(F.col("pu_zone").isNotNull() & F.col("pickup_ts").isNotNull())
            .groupBy(F.col("pu_zone").alias("PULocationID"))
            .agg(
                F.sum(
                    F.when(F.col("pickup_ts") >= _millis(target - timedelta(hours=1)), 1).otherwise(0)
                ).alias("lag_1h"),
                F.sum(
                    F.when(F.col("pickup_ts") < _millis(start + timedelta(hours=1)), 1).otherwise(0)
                ).alias("lag_24h"),
            )
        )

        
        boroughs = set(NYC_BOROUGHS)
        zone_ids = [zone.id for zone in TAXI_ZONES.values() if zone.borough in boroughs]

        local_ts = F.from_utc_timestamp(
            F.timestamp_seconds(F.lit(int(target.timestamp()))), "America/New_York"
        )
        features = (
            spark.createDataFrame([(zone_id,) for zone_id in zone_ids], "PULocationID INT")
            .join(lags, "PULocationID", "left")
            .fillna(0, subset=["lag_1h", "lag_24h"])
            .withColumn("hour", F.hour(local_ts).cast("double"))
            .withColumn("dow", (F.dayofweek(local_ts) - 1).cast("double"))
        )

        rows = (
            get_demand_model().predict(spark, features)
            .select(
                "PULocationID",
                "lag_1h",
                F.round(F.greatest(F.col("prediction"), F.lit(0.0)), 1).alias("predicted"),
            )
            .collect()
        )

        hour_start = target.strftime("%Y-%m-%dT%H:%MZ")
        result = [
            {
                "borough": TAXI_ZONES[row.PULocationID].borough,
                "zone": TAXI_ZONES[row.PULocationID].zone,
                "zone_id": row.PULocationID,
                "hour_start": hour_start,
                "predicted": float(row.predicted),
                "last_hour": int(row.lag_1h),
            }
            for row in rows
        ]
        result.sort(key=lambda item: (-item["predicted"], item["zone"].lower()))
        return result