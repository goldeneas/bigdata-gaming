from __future__ import annotations

from functools import lru_cache
from typing import Any, Optional, Protocol

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ..config import get_settings


class DemandModel(Protocol):
    name: str

    def predict(self, spark: SparkSession, features: DataFrame) -> DataFrame:
        """features: PULocationID, hour, dow, lag_1h, lag_24h -> adds a "prediction" column."""
        ...


class RandomForestDemandModel:

    name = "rf"

    def __init__(self, path: str) -> None:
        self._path = path
        self._model: Optional[Any] = None

    def predict(self, spark: SparkSession, features: DataFrame) -> DataFrame:
        if self._model is None:
            from pyspark.ml import PipelineModel

            self._model = PipelineModel.load(self._path)
        return self._model.transform(
            features.withColumn("zone", F.col("PULocationID").cast("string"))
        )


class XGBoostDemandModel:

    name = "xgb"
    FEATURES = ["zone_avg", "PULocationID", "hour", "dow", "lag_1h", "lag_24h"]  

    def __init__(self, path: str, zone_avg_path: str) -> None:
        self._path = path
        self._zone_avg_path = zone_avg_path
        self._model: Optional[Any] = None

    def predict(self, spark: SparkSession, features: DataFrame) -> DataFrame:
        from pyspark.ml.feature import VectorAssembler

        if self._model is None:
            from xgboost.spark import SparkXGBRegressorModel

            self._model = SparkXGBRegressorModel.load(self._path)
        zone_avg = spark.read.parquet(self._zone_avg_path)
        data = (
            features
            .join(zone_avg, "PULocationID", "left")
            .fillna(0.0, subset=["zone_avg"])  
        )
        data = VectorAssembler(inputCols=self.FEATURES, outputCol="features").transform(data)
        return self._model.transform(data)


@lru_cache
def get_demand_model() -> DemandModel:
    """One model object per backend process; the model itself is loaded on first use."""
    settings = get_settings()
    if settings.demand_model == "rf":
        return RandomForestDemandModel(settings.rf_model_path)
    if settings.demand_model == "xgb":
        return XGBoostDemandModel(settings.xgb_model_path, settings.xgb_zone_avg_path)
    raise ValueError(f"Unknown DEMAND_MODEL: {settings.demand_model!r} (use 'rf' or 'xgb')")