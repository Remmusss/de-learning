from __future__ import annotations

import argparse
from typing import TYPE_CHECKING

from pipelines.common.config import Config
from pipelines.common.iceberg import insert_values, write_audit_publish
from pipelines.common.spark import get_spark
from pipelines.common.tables import CLICKSTREAM_SILVER_COLUMNS, silver_ddl
from pipelines.quality.suites import CLICKSTREAM_REJECT_RULES, SILVER_SUITES

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

LATE_THRESHOLD_S = 60
LOOKBACK_HOURS = 2


def normalize(bronze: DataFrame) -> DataFrame:
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    events = bronze.select(
        "event_id",
        "event_type",
        "session_id",
        F.nullif(F.col("user_id"), F.lit("")).alias("user_id"),
        "product_id",
        "order_id",
        F.col("price").alias("price_usd"),
        "quantity",
        "page",
        "referrer",
        "user_agent",
        F.timestamp_millis("event_ts").alias("event_ts"),
        F.timestamp_millis("received_ts").alias("received_ts"),
    )
    first_seen = Window.partitionBy("event_id").orderBy("received_ts")
    return (
        events.withColumn("_rn", F.row_number().over(first_seen))
        .where("_rn = 1")
        .drop("_rn")
        .withColumn("event_date", F.to_date("event_ts"))
        .withColumn("is_late", (F.unix_timestamp("received_ts") - F.unix_timestamp("event_ts")) > LATE_THRESHOLD_S)
    )


def reject_reason():
    from pyspark.sql import functions as F

    reason = F.lit(None).cast("string")
    for name, predicate in reversed(CLICKSTREAM_REJECT_RULES):
        reason = F.when(F.expr(f"coalesce({predicate}, false)"), F.lit(name)).otherwise(reason)
    return reason


def main(argv: list[str] | None = None) -> None:
    from pyspark.sql import functions as F

    argparse.ArgumentParser(prog="silver_clickstream").parse_args(argv)
    cfg = Config()
    spark = get_spark("silver_clickstream", cfg)
    for statement in silver_ddl(cfg):
        spark.sql(statement)

    target = cfg.table("silver", "clickstream")
    watermark_ms = spark.sql(
        f"SELECT unix_millis(max(received_ts) - INTERVAL {LOOKBACK_HOURS} HOURS) AS ms FROM {target}"
    ).collect()[0]["ms"]
    bronze = spark.table(cfg.table("bronze", "clickstream"))
    if watermark_ms is not None:
        bronze = bronze.where(F.col("received_ts") >= watermark_ms)

    classified = normalize(bronze).withColumn("reject_reason", reject_reason())
    columns = list(CLICKSTREAM_SILVER_COLUMNS)
    classified.where("reject_reason IS NULL").select(*columns).createOrReplaceTempView("clean_events")
    rejected = classified.where("reject_reason IS NOT NULL").select(*columns, "reject_reason")

    if spark.table("clean_events").limit(1).count() > 0:
        min_ts = spark.sql(
            "SELECT date_format(min(event_ts), 'yyyy-MM-dd HH:mm:ss.SSSSSS') AS ts FROM clean_events"
        ).collect()[0]["ts"]
        with write_audit_publish(spark, target, SILVER_SUITES["clickstream"]):
            spark.sql(f"""
                MERGE INTO {target} t
                USING clean_events s
                ON t.event_id = s.event_id AND t.event_ts >= TIMESTAMP '{min_ts}'
                WHEN NOT MATCHED THEN {insert_values(columns)}
            """)
    rejected.createOrReplaceTempView("rejected_events")
    spark.sql(f"""
        MERGE INTO {cfg.table("silver", "clickstream_quarantine")} t
        USING rejected_events s
        ON t.event_id = s.event_id
        WHEN NOT MATCHED THEN {insert_values([*columns, "reject_reason"])}
    """)
