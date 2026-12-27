"""Backend settings, read from environment variables.

pydantic-settings matches each field to the upper-case variable of the same
name (``REDIS_HOST``, ``SPARK_MASTER``, ``KAFKA_BOOTSTRAP_SERVERS`` ...); the
defaults suit a local run against services on localhost.
"""

from __future__ import annotations

from functools import lru_cache
from typing import Optional

from pydantic import SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """All runtime configuration of the backend (Redis, Spark/HBase, Kafka)."""

    model_config = SettingsConfigDict(extra="ignore")

    # Redis: result cache shared by all analytics (see cache.py).
    redis_host: str = "localhost"
    redis_port: int = 6379
    redis_db: int = 0
    redis_username: Optional[str] = None
    redis_password: Optional[SecretStr] = None
    redis_ssl: bool = False
    redis_socket_timeout: float = 5.0

    # Spark session and the HBase connector it uses for the history tables.
    # Unset values are simply not passed to Spark (see SparkService).
    spark_master: str = "local[*]"
    spark_app_name: str = "bigdata-gaming-backend"
    spark_shuffle_partitions: int = 4
    spark_jars: Optional[str] = None
    spark_hadoop_fs_default_fs: Optional[str] = None
    hbase_zookeeper_quorum: Optional[str] = None
    hbase_zookeeper_port: Optional[int] = None
    hbase_znode_parent: Optional[str] = None

    # Kafka + Confluent Schema Registry for the live flights stream.
    # Every query starts with a fresh checkpoint (see streaming.collect_stream),
    # so "earliest" means each query reads the topic from the beginning.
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
        """Treat ``REDIS_USERNAME=""`` (common in manifests) as "no auth"."""
        return None if value == "" else value



@lru_cache
def get_settings() -> Settings:
    """Settings singleton: the environment is read once per process."""
    return Settings()
