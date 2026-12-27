"""POST /analytics/forecast-quality: how close the demand model gets at JFK.

A prediction can only be checked once its hour is over, so nothing is stored
when it is made. Instead the model is run again for past hours, with only what
was known when each hour started, and compared with the pickups that followed.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ..demand_model import get_demand_model, with_new_york_time
from ..service import AnalyticsService
from ..time_utils import dt_to_utc
from .taxi_pickups_by_hour import TaxiPickupsByHour


JFK_ZONE_ID = 132
MODEL_LABELS = {"xgb": "XGBoost", "rf": "Random forest"}

# Hours without records are counted as 0. JFK never goes this long without a
# single pickup, so a longer run of zeros is missing data, not a quiet night.
MIN_GAP_HOURS = 6


def known_hours(counts: list[int]) -> list[bool]:
    """False for the hours inside a run of MIN_GAP_HOURS or more zeros."""
    known = [True] * len(counts)
    start = 0
    for index in range(len(counts) + 1):
        if index < len(counts) and counts[index] == 0:
            continue
        if index - start >= MIN_GAP_HOURS:
            known[start:index] = [False] * (index - start)
        start = index + 1
    return known


class ForecastQuality(AnalyticsService[dict[str, Any]]):
    """Forecast and actual JFK pickups for the last ``days * 24`` completed hours.

    Returns ``{"model", "mae", "hours": [{"datetime", "forecast", "actual"}]}``,
    oldest first, with ``datetime`` = END of the hour as in taxi-pickups-by-hour.
    ``mae`` is the mean absolute error in pickups (null without hours). Hours
    are left out when they, or the hours the model needs, have no records.
    """

    name = "forecast-quality"
    cache_ttl_seconds = 300

    def __init__(self, days: int, now: datetime) -> None:
        if days < 1:
            raise ValueError("days must be at least 1")

        self._days = days
        self._window_end = dt_to_utc(now).replace(minute=0, second=0, microsecond=0)

    @property
    def cache_key(self) -> str:
        end = self._window_end.strftime("%Y-%m-%dT%H")
        return f"analytics:{self.name}:{get_demand_model().name}:{self._days}:{end}"

    def compute(self, spark: SparkSession) -> dict[str, Any]:
        # One extra day: the first hours need the same hour a day earlier.
        pickups = TaxiPickupsByHour(
            self._days + 1, now=self._window_end, zone=JFK_ZONE_ID
        ).compute(spark)
        counts = [entry["count"] for entry in pickups]
        known = known_hours(counts)
        first_hour = self._window_end - timedelta(hours=len(counts))

        rows = [
            (
                index,
                int((first_hour + timedelta(hours=index)).timestamp()),
                JFK_ZONE_ID,
                counts[index - 1],
                counts[index - 24],
            )
            for index in range(24, len(counts))
            if known[index] and known[index - 1] and known[index - 24]
        ]

        model = get_demand_model()
        hours = []
        if rows:
            features = with_new_york_time(
                spark.createDataFrame(
                    rows,
                    "idx INT, hour_start BIGINT, PULocationID INT, "
                    "lag_1h BIGINT, lag_24h BIGINT",
                ),
                F.col("hour_start"),
            )
            predictions = {
                row.idx: max(0.0, float(row.prediction))
                for row in model.predict(spark, features)
                .select("idx", "prediction")
                .collect()
            }
            hours = [
                {
                    "datetime": pickups[index]["datetime"],
                    "forecast": round(predictions[index], 1),
                    "actual": counts[index],
                }
                for index in sorted(predictions)
            ]

        errors = [abs(hour["forecast"] - hour["actual"]) for hour in hours]
        return {
            "model": MODEL_LABELS.get(model.name, model.name),
            "mae": round(sum(errors) / len(errors), 1) if errors else None,
            "hours": hours,
        }
