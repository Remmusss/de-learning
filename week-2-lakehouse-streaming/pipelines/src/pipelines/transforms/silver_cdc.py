from __future__ import annotations

import argparse
import logging
from typing import TYPE_CHECKING

from pipelines.common.config import Config
from pipelines.common.iceberg import insert_values, write_audit_publish
from pipelines.common.spark import get_spark
from pipelines.common.tables import CDC_META, SOURCE_TABLES, SourceTable, silver_ddl
from pipelines.quality.suites import SILVER_SUITES

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

log = logging.getLogger(__name__)
LATE_ARRIVAL_SAFETY = "INTERVAL 1 HOUR"


def latest_changes(bronze: DataFrame, spec: SourceTable) -> DataFrame:
    from pyspark.sql import Window
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType, StructField, StructType

    raw_schema = StructType([StructField(c, StringType()) for c in spec.columns])
    parsed = bronze.select(F.from_json("row_json", raw_schema).alias("r"), "op", "seq", "source_ts", "ingested_at")
    typed = [F.col(f"r.{name}").cast(dtype).alias(name) for name, dtype in spec.columns.items()]
    meta = [
        F.col("op").alias("_op"),
        F.col("seq").alias("_seq"),
        (F.col("op") == "d").alias("_is_deleted"),
        F.col("source_ts").alias("_source_ts"),
        F.col("ingested_at").alias("_ingested_at"),
    ]
    latest_first = Window.partitionBy(*spec.keys).orderBy(F.col("_seq").desc(), F.col("_ingested_at").desc())
    return (
        parsed.select(*typed, *meta)
        .withColumn("_rn", F.row_number().over(latest_first))
        .where("_rn = 1")
        .drop("_rn")
        .select(*spec.columns, *CDC_META)
    )


def merge_sql(target: str, spec: SourceTable, source_view: str) -> str:
    columns = [*spec.columns, *CDC_META]
    on = " AND ".join(f"t.{k} = s.{k}" for k in spec.keys)
    updates = ", ".join(f"t.{c} = s.{c}" for c in columns)
    return f"""
        MERGE INTO {target} t
        USING {source_view} s
        ON {on}
        WHEN MATCHED AND s._seq > t._seq THEN UPDATE SET {updates}
        WHEN NOT MATCHED THEN {insert_values(columns)}
    """


def process_table(spark: SparkSession, cfg: Config, spec: SourceTable) -> None:
    target = cfg.table("silver", spec.name)
    since = spark.sql(f"SELECT max(_ingested_at) - {LATE_ARRIVAL_SAFETY} AS ts FROM {target}").collect()[0]["ts"]
    bronze = spark.table(cfg.table("bronze", "cdc_events")).where(f"source_table = '{spec.name}'")
    if since is not None:
        bronze = bronze.where(bronze.ingested_at >= since)
    changes = latest_changes(bronze, spec)
    view = f"changes_{spec.name}"
    changes.createOrReplaceTempView(view)
    if changes.limit(1).count() == 0:
        log.info("no new changes for %s", spec.name)
        return
    with write_audit_publish(spark, target, SILVER_SUITES[spec.name]):
        spark.sql(merge_sql(target, spec, view))


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="silver_cdc")
    parser.add_argument("--table", choices=[*SOURCE_TABLES, "all"], default="all")
    args = parser.parse_args(argv)
    cfg = Config()
    spark = get_spark("silver_cdc", cfg)
    for statement in silver_ddl(cfg):
        spark.sql(statement)
    tables = SOURCE_TABLES.values() if args.table == "all" else [SOURCE_TABLES[args.table]]
    for spec in tables:
        process_table(spark, cfg, spec)
