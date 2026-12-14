from __future__ import annotations

from typing import Optional

from pyspark.sql import SparkSession

from .config import Settings


class SparkService:
    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._session: Optional[SparkSession] = None

    def session(self) -> SparkSession:
        if self._session is None:
            self._session = (
                SparkSession.builder
                .appName(self._settings.spark_app_name)
                .master(self._settings.spark_master)
                .config(
                    "spark.sql.shuffle.partitions",
                    str(self._settings.spark_shuffle_partitions),
                )
                .getOrCreate()
            )
        return self._session

    def stop(self) -> None:
        if self._session is not None:
            self._session.stop()
            self._session = None
