"""Base class of every analytics computation."""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import ClassVar, Generic, TypeVar

from pyspark.sql import SparkSession


ResultT = TypeVar("ResultT")


class AnalyticsService(ABC, Generic[ResultT]):
    """One cacheable analytics result.

    A subclass is built per request with its parameters (window, zone, the
    reference ``now``) and must give a ``name`` and a
    ``compute`` that returns JSON-serialisable data. Subclasses override
    ``cache_key`` to include every parameter that changes the result, so two
    requests share a Redis entry only when they would compute the same thing.
    """

    name: ClassVar[str]
    # How long Redis keeps a result (see cache.py); a service can set its own.
    cache_ttl_seconds: ClassVar[int] = 600

    @property
    def cache_key(self) -> str:
        # Default: one entry per service. Only right for a service without
        # parameters; all current services override it.
        return f"analytics:{self.name}"

    @abstractmethod
    def compute(self, spark: SparkSession) -> ResultT:
        """Run the Spark job; only called on a cache miss."""
        raise NotImplementedError
