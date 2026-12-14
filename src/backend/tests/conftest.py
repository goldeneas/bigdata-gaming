from __future__ import annotations

import copy
import sys
import tempfile
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable, Iterator, Sequence

import pytest


ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


NOW = datetime(2026, 12, 14, 12, 0, tzinfo=timezone.utc)
TAXI_SCHEMA = "row_key STRING, pu_zone INT, pickup_ts BIGINT"


class FrozenDateTime(datetime):
    @classmethod
    def now(cls, tz: Any = None) -> datetime:
        if tz is None:
            return NOW.replace(tzinfo=None)
        return NOW.astimezone(tz)


def row_key(when: datetime) -> str:
    return when.strftime("%Y-%m-%dT%H:%M:%S")


def epoch_millis(when: datetime) -> int:
    return int(when.timestamp() * 1000)


def taxi_row(when: datetime, zone: int | None) -> tuple[str, int | None, int]:
    return (row_key(when), zone, epoch_millis(when))


def taxi_frame(spark: Any, rows: Iterable[tuple[Any, ...]]) -> Any:
    return spark.createDataFrame(list(rows), schema=TAXI_SCHEMA)


def make_hbase_reader(
    frame: Any,
    calls: dict[str, int] | None = None,
) -> Callable[[Any, Any, Sequence[str]], Any]:
    def read_hbase(_spark: Any, _table: Any, columns: Sequence[str]) -> Any:
        if calls is not None:
            calls["read_hbase"] = calls.get("read_hbase", 0) + 1
        selected = tuple(dict.fromkeys(("row_key", *columns)))
        return frame.select(*selected)

    return read_hbase


class MemoryCache:
    def __init__(self) -> None:
        self.data: dict[str, Any] = {}
        self.ttls: dict[str, int] = {}

    def get_json(self, key: str) -> Any:
        return copy.deepcopy(self.data.get(key))

    def set_json(self, key: str, value: Any, ttl_seconds: int) -> None:
        self.data[key] = copy.deepcopy(value)
        self.ttls[key] = ttl_seconds

    def ping(self) -> bool:
        return True

    def close(self) -> None:
        pass


class FailingCache(MemoryCache):
    def ping(self) -> bool:
        from redis.exceptions import RedisError

        raise RedisError("connection refused")


class StubAnalytics:
    def __init__(self, result: Any = None) -> None:
        self.result = result
        self.calls: list[Any] = []

    def get(self, service: Any) -> Any:
        self.calls.append(service)
        return self.result


class SparkSessionProvider:
    def __init__(self, session: Any) -> None:
        self._session = session

    def session(self) -> Any:
        return self._session


@pytest.fixture(scope="session")
def spark() -> Iterator[Any]:
    from pyspark.sql import SparkSession

    with tempfile.TemporaryDirectory(prefix="spark-warehouse-") as warehouse:
        session = (
            SparkSession.builder
            .master("local[1]")
            .appName("bigdata-gaming-backend-tests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.sql.warehouse.dir", warehouse)
            .getOrCreate()
        )
        session.sparkContext.setLogLevel("ERROR")
        try:
            yield session
        finally:
            session.stop()


@pytest.fixture()
def open_api_client(monkeypatch: pytest.MonkeyPatch) -> Callable[..., Any]:
    @contextmanager
    def open_client(
        analytics: Any | None = None,
        cache: Any | None = None,
    ) -> Iterator[tuple[Any, Any, Any]]:
        from fastapi.testclient import TestClient

        from src.backend import main

        cache = cache if cache is not None else MemoryCache()
        analytics = analytics if analytics is not None else StubAnalytics()

        with TestClient(main.app) as client:
            main.app.state.cache = cache
            main.app.state.analytics = analytics
            yield client, cache, analytics

    return open_client
