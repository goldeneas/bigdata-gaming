from __future__ import annotations

from dataclasses import dataclass
from typing import Mapping, Sequence

from pyspark.sql import DataFrame, SparkSession


@dataclass(frozen=True)
class HBaseTable:
    name: str
    column_family: str
    columns: Mapping[str, str]


def read_hbase(
    spark: SparkSession,
    table: HBaseTable,
    columns: Sequence[str],
) -> DataFrame:
    selected = tuple(dict.fromkeys(columns))
    unknown = set(selected) - set(table.columns)
    if unknown:
        raise ValueError(
            f"Unknown columns for {table.name}: {', '.join(sorted(unknown))}"
        )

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
        .option("hbase.spark.use.hbasecontext", "false")
        .option("hbase.spark.pushdown.columnfilter", "false")
        .load()
    )
