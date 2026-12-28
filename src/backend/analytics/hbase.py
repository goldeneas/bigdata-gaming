"""Reading HBase tables into Spark DataFrames (hbase-spark connector).

The history tables (``taxis``, ``flights``) use row keys that start with the
event time in UTC as ``yyyy-MM-ddTHH:mm:ss``, so the services select a time
window with a plain string range on ``row_key``.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from functools import reduce
from typing import Mapping, Sequence

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col


@dataclass(frozen=True)
class HBaseTable:
    """An HBase table, its column family and the typed columns we read.

    ``columns`` maps column qualifier -> Spark SQL type of the stored value.
    """

    name: str
    column_family: str
    columns: Mapping[str, str]


def read_hbase(
    spark: SparkSession,
    table: HBaseTable,
    columns: Sequence[str],
) -> DataFrame:
    """DataFrame with ``row_key`` plus the requested ``columns``.

    Only the requested columns are mapped (duplicates dropped, order kept);
    asking for a column not declared on ``table`` raises ValueError.
    """
    selected = tuple(dict.fromkeys(columns))
    unknown = set(selected) - set(table.columns)
    if unknown:
        raise ValueError(
            f"Unknown columns for {table.name}: {', '.join(sorted(unknown))}"
        )

    # Connector mapping syntax: "<spark name> <TYPE> <family>:<qualifier>";
    # ":key" is the HBase row key.
    mapping = [
        "row_key STRING :key",
        *(
            f"{name} {table.columns[name]} {table.column_family}:{name}"
            for name in selected
        ),
    ]

    return (
        spark.read
        .format("org.apache.hadoop.hbase.spark")
        .option("hbase.table", table.name)
        .option("hbase.columns.mapping", ", ".join(mapping))
        # No pre-registered HBaseContext: the connector connects with the
        # spark.hadoop.hbase.* settings from SparkService.
        .option("hbase.spark.use.hbasecontext", "false")
        .option("hbase.spark.pushdown.columnfilter", "false")
        .load()
    )


def split_by_day(rows: DataFrame, start: datetime, end: datetime) -> DataFrame:
    """The rows of [start, end), as one HBase scan per day.

    Spark runs the scans in parallel (as many as SPARK_MASTER has threads);
    a single scan over the whole window would read the days one by one. The
    ranges don't overlap or leave gaps, so the rows are the same as with one scan.
    """
    days = []
    while start < end:
        day_end = min(start + timedelta(days=1), end)
        days.append(
            rows.where(col("row_key") >= start.strftime("%Y-%m-%dT%H:%M:%S"))
            .where(col("row_key") < day_end.strftime("%Y-%m-%dT%H:%M:%S"))
        )
        start = day_end
    return reduce(DataFrame.union, days)
