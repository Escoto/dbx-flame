"""Delta versions: a table's current one, and a read pinned to one."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, Row, SparkSession


def table_version(spark: SparkSession, table: str) -> int | None:
    """The table's current Delta version, or None when it doesn't exist yet."""
    if not spark.catalog.tableExists(table):
        return None
    commit = last_commit(spark, table)
    return commit["version"] if commit else None


def last_commit(spark: SparkSession, table: str) -> Row | None:
    history = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").collect()
    return history[0] if history else None


def at_version(spark: SparkSession, table: str, version: int) -> DataFrame:
    """The table as it was at `version`, however often the frame is evaluated."""
    return spark.read.option("versionAsOf", version).table(table)
