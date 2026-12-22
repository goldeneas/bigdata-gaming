"""Reading a Kafka topic with Spark Structured Streaming, as a one-off batch.

Used only for "right now" data (flights-landing-soon); history comes from
HBase. Messages are Avro in the Confluent wire format, decoded with the
latest schema from the Schema Registry.
"""

from __future__ import annotations

import json
import shutil
import tempfile
from dataclasses import dataclass
from typing import Any, Optional, Sequence
from urllib.parse import quote
from urllib.request import urlopen

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.avro.functions import from_avro
from pyspark.sql.types import TimestampType

from ..config import Settings, get_settings


@dataclass(frozen=True)
class KafkaStream:
    """A topic, its Schema Registry subject, and the timestamp fields to
    convert to epoch milliseconds."""

    topic: str
    schema_subject: str
    timestamp_columns: Sequence[str] = ()


def fetch_schema(settings: Settings, subject: str) -> str:
    """Latest Avro schema (JSON string) registered for ``subject``."""
    encoded_subject = quote(subject, safe="")
    url = (
        f"{settings.schema_registry_url.rstrip('/')}"
        f"/subjects/{encoded_subject}/versions/latest"
    )
    with urlopen(url, timeout=settings.schema_registry_timeout) as response:
        return json.load(response)["schema"]


def decode_avro_value(value: Column, schema: str) -> Column:
    """Decode an Avro message value into a struct column.

    Confluent serializers prefix each message with a magic byte 0x00 and a
    4-byte schema id; that 5-byte header is stripped before ``from_avro``.
    Values without the header are decoded as plain Avro.
    """
    payload = F.when(
        F.expr("hex(substring(value, 1, 1)) = '00'"),
        F.expr("substring(value, 6, length(value) - 5)"),
    ).otherwise(value)
    return from_avro(payload, schema)


# Avro timestamp-millis fields arrive as Spark timestamps; turn them back into
# epoch milliseconds so the API returns plain numbers (as the frontend expects).
def _normalize_timestamps(
    frame: DataFrame,
    columns: Sequence[str],
) -> DataFrame:
    for name in columns:
        if (
            name in frame.columns
            and isinstance(frame.schema[name].dataType, TimestampType)
        ):
            frame = frame.withColumn(name, F.unix_millis(F.col(name)))
    return frame


def read_kafka_stream(
    spark: SparkSession,
    source: KafkaStream,
    settings: Optional[Settings] = None,
) -> DataFrame:
    """Streaming DataFrame of the decoded records of ``source.topic``.

    Null values (e.g. tombstones) are skipped; ``failOnDataLoss`` is off so
    expired offsets do not fail the query.
    """
    settings = settings or get_settings()
    schema = fetch_schema(settings, source.schema_subject)
    frame = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
        .option("subscribe", source.topic)
        .option("startingOffsets", settings.kafka_starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
        .where(F.col("value").isNotNull())
        .select(decode_avro_value(F.col("value"), schema).alias("record"))
        .select("record.*")
    )
    return _normalize_timestamps(frame, source.timestamp_columns)


def epoch_millis(frame: DataFrame, name: str) -> Column:
    """Column ``name`` as epoch milliseconds, whether stored as timestamp or number."""
    column = frame[name]
    if isinstance(frame.schema[name].dataType, TimestampType):
        return F.unix_millis(column)
    return column.cast("long")


def collect_stream(frame: DataFrame) -> list[dict[str, Any]]:
    """Collect every row of ``frame`` into Python dicts.

    A streaming frame is run once with ``availableNow``: it processes what
    is in the topic right now and stops. The throw-away checkpoint means
    every call starts again from ``kafka_starting_offsets``. Plain (batch)
    frames, as used in tests, are simply collected.
    """
    if not frame.isStreaming:
        return [row.asDict(recursive=True) for row in frame.collect()]

    records: list[dict[str, Any]] = []

    def collect_batch(batch: DataFrame, _batch_id: int) -> None:
        records.extend(row.asDict(recursive=True) for row in batch.collect())

    checkpoint = tempfile.mkdtemp(prefix="analytics-stream-")
    query = None
    try:
        query = (
            frame.writeStream
            .outputMode("append")
            .foreachBatch(collect_batch)
            .option("checkpointLocation", checkpoint)
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination()
    finally:
        if query is not None and query.isActive:
            query.stop()
        shutil.rmtree(checkpoint, ignore_errors=True)

    return records
