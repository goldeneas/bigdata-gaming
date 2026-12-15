from __future__ import annotations

from abc import ABC, abstractmethod
from typing import ClassVar, Generic, TypeVar

from pyspark.sql import SparkSession


ResultT = TypeVar("ResultT")


class AnalyticsService(ABC, Generic[ResultT]):
    name: ClassVar[str]
    cache_ttl_seconds: ClassVar[int]

    @property
    def cache_key(self) -> str:
        return f"analytics:{self.name}"

    @abstractmethod
    def compute(self, spark: SparkSession) -> ResultT:
        raise NotImplementedError
