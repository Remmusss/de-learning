from __future__ import annotations

import argparse
import logging
from typing import TYPE_CHECKING

from pipelines.common.config import Config
from pipelines.common.spark import get_spark
from pipelines.common.tables import SOURCE_TABLES, bronze_ddl

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

log = logging.getLogger(__name__)
DEBEZIUM_TOPICS = r"^shop\.public\..*"
DMS_OPS = {"I": "c", "U": "u", "D": "d"}


def debezium_to_bronze(raw: DataFrame) -> DataFrame:
    from pyspark.sql import functions as F

    value = F.col("value").cast("string")
    return raw.select(
        F.get_json_object(value, "$.source.table").alias("source_table"),
        F.get_json_object(value, "$.op").alias("op"),
        F.get_json_object(value, "$.source.lsn").cast("bigint").alias("seq"),
        F.timestamp_millis(F.get_json_object(value, "$.source.ts_ms").cast("bigint")).alias("source_ts"),
        F.col("key").cast("string").alias("key_json"),
        F.coalesce(F.get_json_object(value, "$.after"), F.get_json_object(value, "$.before")).alias("row_json"),
        F.current_timestamp().alias("ingested_at"),
    ).where(F.col("op").isin("c", "u", "d", "r"))


def dms_to_bronze(raw: DataFrame, table: str, columns: list[str]) -> DataFrame:
    from pyspark.sql import functions as F

    op = F.coalesce(F.col("Op"), F.lit("I"))
    mapping = F.create_map(*[F.lit(x) for kv in DMS_OPS.items() for x in kv])
    return raw.select(
        F.lit(table).alias("source_table"),
        mapping[op].alias("op"),
        F.unix_micros(F.col("_dms_ts")).alias("seq"),
        F.col("_dms_ts").alias("source_ts"),
        F.to_json(F.struct(*[F.col(k) for k in SOURCE_TABLES[table].keys])).alias("key_json"),
        F.to_json(F.struct(*[F.col(c) for c in columns])).alias("row_json"),
        F.current_timestamp().alias("ingested_at"),
    )


def run_local(spark: SparkSession, cfg: Config, target: str) -> None:
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.kafka_bootstrap)
        .option("subscribePattern", DEBEZIUM_TOPICS)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", 200_000)
        .load()
    )
    query = (
        debezium_to_bronze(raw)
        .writeStream.format("iceberg")
        .outputMode("append")
        .trigger(availableNow=True)
        .option("checkpointLocation", f"{cfg.checkpoint_root}/cdc_to_bronze")
        .toTable(target)
    )
    query.awaitTermination()


def run_aws(spark: SparkSession, cfg: Config, target: str) -> None:
    for name, spec in SOURCE_TABLES.items():
        path = f"{cfg.landing_uri}/dms/public/{name}/"
        try:
            schema = spark.read.parquet(path).schema
        except Exception as exc:
            if "PATH_NOT_FOUND" in str(exc) or "Path does not exist" in str(exc):
                log.warning("no DMS output yet for %s", name)
                continue
            raise
        raw = spark.readStream.schema(schema).parquet(path)
        query = (
            dms_to_bronze(raw, name, list(spec.columns))
            .writeStream.format("iceberg")
            .outputMode("append")
            .trigger(availableNow=True)
            .option("checkpointLocation", f"{cfg.checkpoint_root}/cdc_to_bronze/{name}")
            .toTable(target)
        )
        query.awaitTermination()


def main(argv: list[str] | None = None) -> None:
    argparse.ArgumentParser(prog="cdc_to_bronze").parse_args(argv)
    cfg = Config()
    spark = get_spark("cdc_to_bronze", cfg)
    for statement in bronze_ddl(cfg):
        spark.sql(statement)
    target = cfg.table("bronze", "cdc_events")
    if cfg.is_aws:
        run_aws(spark, cfg, target)
    else:
        run_local(spark, cfg, target)
