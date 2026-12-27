"""Owns the single SparkSession of the backend process."""

from __future__ import annotations

from typing import Optional

from pyspark.sql import SparkSession

from .config import Settings


class SparkService:
    """Creates the SparkSession lazily, so the API (and /health) starts fast
    and Spark only boots on the first cache miss."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._session: Optional[SparkSession] = None

    def session(self) -> SparkSession:
        """Return the shared session, creating it on first use.

        The session time zone is pinned to UTC so DATE_FORMAT and
        timestamp_millis in the analytics SQL produce UTC hours regardless of
        the machine's local zone.
        """
        if self._session is None:
            builder = (
                SparkSession.builder
                .appName(self._settings.spark_app_name)
                .master(self._settings.spark_master)
                .config(
                    "spark.sql.shuffle.partitions",
                    str(self._settings.spark_shuffle_partitions),
                )
                .config("spark.sql.session.timeZone", "UTC")
            )
            for key, value in self._configuration().items():
                builder = builder.config(key, value)
            self._session = builder.getOrCreate()
        return self._session

    def _configuration(self) -> dict[str, str]:
        """Optional Spark/HBase settings; unset ones are left to Spark's defaults."""
        configuration = {
            "spark.jars": self._settings.spark_jars,
            "spark.hadoop.fs.defaultFS": self._settings.spark_hadoop_fs_default_fs,
            "spark.hadoop.hbase.zookeeper.quorum": self._settings.hbase_zookeeper_quorum,
            "spark.hadoop.zookeeper.znode.parent": self._settings.hbase_znode_parent,
        }
        values = {
            key: value for key, value in configuration.items() if value is not None
        }
        if self._settings.hbase_zookeeper_port is not None:
            values["spark.hadoop.hbase.zookeeper.property.clientPort"] = str(
                self._settings.hbase_zookeeper_port
            )
        return values

    def stop(self) -> None:
        if self._session is not None:
            self._session.stop()
            self._session = None
