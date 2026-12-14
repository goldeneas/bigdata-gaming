from __future__ import annotations

from functools import lru_cache
from typing import Optional

from pydantic import SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(extra="ignore")

    redis_host: str = "localhost"
    redis_port: int = 6379
    redis_db: int = 0
    redis_username: Optional[str] = None
    redis_password: Optional[SecretStr] = None
    redis_ssl: bool = False
    redis_socket_timeout: float = 5.0

    spark_master: str = "local[*]"
    spark_app_name: str = "bigdata-gaming-backend"
    spark_shuffle_partitions: int = 4

    @field_validator("redis_username", "redis_password", mode="before")
    @classmethod
    def empty_string_to_none(cls, value: object) -> object:
        return None if value == "" else value


@lru_cache
def get_settings() -> Settings:
    return Settings()
