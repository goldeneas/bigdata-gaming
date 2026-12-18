"""Cache-or-compute runner shared by all analytics endpoints."""

from __future__ import annotations

from typing import TypeVar, cast

from ..cache import Cache
from ..spark import SparkService
from .service import AnalyticsService


ResultT = TypeVar("ResultT")


class AnalyticsExecutor:
    """Returns a service's result from the cache, or computes and stores it.

    There is no locking: two simultaneous misses for the same key both run
    the Spark job, and the later write wins.
    """

    def __init__(self, cache: Cache, spark: SparkService) -> None:
        self._cache = cache
        self._spark = spark

    def get(self, service: AnalyticsService[ResultT]) -> ResultT:
        """Look up ``service.cache_key``; on a miss run ``compute`` and cache
        the result for ``service.cache_ttl_seconds``."""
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
