"""Result cache for the analytics: JSON values in Redis with a TTL."""

from __future__ import annotations

import json
from typing import Any, Protocol

import redis

from .config import Settings


class Cache(Protocol):
    """What AnalyticsExecutor needs from a cache (tests use an in-memory one)."""

    def get_json(self, key: str) -> Any:
        """Return the decoded value, or None on a miss or expired key."""
        ...

    def set_json(self, key: str, value: Any, ttl_seconds: int) -> None:
        """Store ``value`` as JSON; Redis drops it after ``ttl_seconds``."""
        ...


class RedisCache:
    """Cache backed by Redis; also used by ``/health`` to check Redis is up."""

    def __init__(self, settings: Settings) -> None:
        password = (
            settings.redis_password.get_secret_value()
            if settings.redis_password is not None
            else None
        )
        self.client = redis.Redis(
            host=settings.redis_host,
            port=settings.redis_port,
            db=settings.redis_db,
            username=settings.redis_username,
            password=password,
            ssl=settings.redis_ssl,
            decode_responses=True,
            socket_connect_timeout=settings.redis_socket_timeout,
            socket_timeout=settings.redis_socket_timeout,
        )

    def ping(self) -> bool:
        return bool(self.client.ping())

    def get_json(self, key: str) -> Any:
        value = self.client.get(key)
        if value is None:
            return None
        return json.loads(value)

    def set_json(self, key: str, value: Any, ttl_seconds: int) -> None:
        self.client.set(key, json.dumps(value), ex=ttl_seconds)

    def close(self) -> None:
        self.client.close()
