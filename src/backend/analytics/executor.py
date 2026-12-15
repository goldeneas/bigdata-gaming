from __future__ import annotations

from typing import TypeVar, cast

from ..cache import Cache
from ..spark import SparkService
from .service import AnalyticsService


ResultT = TypeVar("ResultT")


class AnalyticsExecutor:
    def __init__(self, cache: Cache, spark: SparkService) -> None:
        self._cache = cache
        self._spark = spark

    def get(self, service: AnalyticsService[ResultT]) -> ResultT:
        cached = self._cache.get_json(service.cache_key)
        if cached is not None:
            return cast(ResultT, cached)

        result = service.compute(self._spark.session())
        self._cache.set_json(
            service.cache_key,
            result,
            service.cache_ttl_seconds,
        )
        return result
