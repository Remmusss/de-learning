from __future__ import annotations

import logging
from collections.abc import Iterator
from contextlib import contextmanager
from typing import TYPE_CHECKING

from pipelines.quality.checks import Check, run_checks

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

log = logging.getLogger(__name__)
AUDIT_BRANCH = "audit"


def has_snapshot(spark: SparkSession, table: str) -> bool:
    return spark.sql(f"SELECT 1 FROM {table}.snapshots LIMIT 1").count() > 0


def identifier(table: str) -> str:
    return table.split(".", 1)[1]


def insert_values(columns: list[str], alias: str = "s") -> str:
    return f"INSERT ({', '.join(columns)}) VALUES ({', '.join(f'{alias}.{c}' for c in columns)})"


@contextmanager
def write_audit_publish(spark: SparkSession, table: str, checks: list[Check]) -> Iterator[None]:
    if not has_snapshot(spark, table):
        yield
        run_checks(spark, table, checks)
        return
    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('write.wap.enabled'='true')")
    spark.sql(f"ALTER TABLE {table} CREATE OR REPLACE BRANCH {AUDIT_BRANCH}")
    spark.conf.set("spark.wap.branch", AUDIT_BRANCH)
    try:
        yield
    finally:
        spark.conf.unset("spark.wap.branch")
    results = run_checks(spark, f"{table}.branch_{AUDIT_BRANCH}", checks)
    spark.sql(f"CALL lake.system.fast_forward('{identifier(table)}', 'main', '{AUDIT_BRANCH}')")
    log.info("published %s after checks %s", table, results)
