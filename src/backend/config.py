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
    spark_jars: Optional[str] = None
    spark_hadoop_fs_default_fs: Optional[str] = None
    hbase_zookeeper_quorum: Optional[str] = None
    hbase_zookeeper_port: Optional[int] = None
    hbase_znode_parent: Optional[str] = None

    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_starting_offsets: str = "earliest"
    schema_registry_url: str = "http://localhost:8081"
    schema_registry_timeout: float = 5.0

    demand_model: str = "xgb"  # or "rf"
    rf_model_path: str = "hdfs://namenode:9000/data/models/taxi_demand_rf"
    xgb_model_path: str = "hdfs://namenode:9000/data/models/taxi_demand_xgb_v2"
    xgb_zone_avg_path: str = "hdfs://namenode:9000/data/models/taxi_demand_xgb_zone_avg"

    @field_validator("redis_username", "redis_password", mode="before")
    @classmethod
    def empty_string_to_none(cls, value: object) -> object:
        return None if value == "" else value



@lru_cache
def get_settings() -> Settings:
    return Settings()
