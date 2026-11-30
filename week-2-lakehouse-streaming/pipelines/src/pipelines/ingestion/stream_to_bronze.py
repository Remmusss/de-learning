from __future__ import annotations

import argparse
import json
import urllib.request
from typing import TYPE_CHECKING

from pipelines.common.config import Config
from pipelines.common.spark import get_spark
from pipelines.common.tables import bronze_ddl

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

TOPIC = "shop.clickstream.v1"


def latest_schema(registry_url: str, subject: str) -> str:
    with urllib.request.urlopen(f"{registry_url}/subjects/{subject}/versions/latest", timeout=10) as resp:
        return json.load(resp)["schema"]


def decode(raw: DataFrame, schema: str) -> DataFrame:
    from pyspark.sql import functions as F
    from pyspark.sql.avro.functions import from_avro

    payload = F.expr("substring(value, 6, length(value) - 5)")
    return raw.select(
        from_avro(payload, schema, {"mode": "PERMISSIVE"}).alias("e"),
        F.col("value").alias("raw_value"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.current_timestamp().alias("ingested_at"),
    )


def valid_events(decoded: DataFrame) -> DataFrame:
    from pyspark.sql import functions as F

    return decoded.where(F.col("e.event_id").isNotNull()).select(
        "e.event_id",
        "e.event_type",
        "e.session_id",
        "e.user_id",
        "e.product_id",
        "e.order_id",
        "e.price",
        "e.quantity",
        "e.page",
        "e.referrer",
        "e.user_agent",
        F.unix_millis("e.event_ts").alias("event_ts"),
        F.unix_millis("e.received_ts").alias("received_ts"),
        "kafka_partition",
        "kafka_offset",
        "ingested_at",
    )


def invalid_events(decoded: DataFrame) -> DataFrame:
    from pyspark.sql import functions as F

    return decoded.where(F.col("e.event_id").isNull()).select(
        "raw_value", "kafka_partition", "kafka_offset", "ingested_at"
    )


def main(argv: list[str] | None = None) -> None:
    argparse.ArgumentParser(prog="stream_to_bronze").parse_args(argv)
    cfg = Config()
    if cfg.is_aws:
        raise SystemExit("on AWS clickstream lands in bronze through Kinesis Firehose")
    spark = get_spark("stream_to_bronze", cfg)
    for statement in bronze_ddl(cfg):
        spark.sql(statement)
    schema = latest_schema(cfg.schema_registry_url, f"{TOPIC}-value")
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.kafka_bootstrap)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 500_000)
        .load()
    )
    decoded = decode(raw, schema)
    sinks = [
        (valid_events(decoded), cfg.table("bronze", "clickstream"), "clickstream"),
        (invalid_events(decoded), cfg.table("bronze", "clickstream_dlq"), "clickstream_dlq"),
    ]
    queries = [
        df.writeStream.format("iceberg")
        .outputMode("append")
        .trigger(availableNow=True)
        .option("checkpointLocation", f"{cfg.checkpoint_root}/stream_to_bronze/{name}")
        .toTable(table)
        for df, table, name in sinks
    ]
    for query in queries:
        query.awaitTermination()
