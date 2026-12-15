from __future__ import annotations

import json
from typing import Any, Protocol

import redis

from .config import Settings


class Cache(Protocol):
    def get_json(self, key: str) -> Any:
        ...

    def set_json(self, key: str, value: Any, ttl_seconds: int) -> None:
        ...


class RedisCache:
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
