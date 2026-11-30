from __future__ import annotations

import os

from pipelines.common.config import Config

TOPIC = "shop.clickstream.v1"


def source_ddl(cfg: Config, group_id: str) -> str:
    return f"""
        CREATE TABLE clickstream (
          event_id STRING,
          event_type STRING,
          session_id STRING,
          user_id STRING,
          product_id STRING,
          price DOUBLE,
          quantity INT,
          event_ts TIMESTAMP(3),
          WATERMARK FOR event_ts AS event_ts - INTERVAL '30' SECOND
        ) WITH (
          'connector' = 'kafka',
          'topic' = '{TOPIC}',
          'properties.bootstrap.servers' = '{cfg.kafka_bootstrap}',
          'properties.group.id' = '{group_id}',
          'properties.auto.offset.reset' = 'earliest',
          'scan.startup.mode' = 'group-offsets',
          'format' = 'avro-confluent',
          'avro-confluent.url' = '{cfg.schema_registry_url}'
        )"""


def jdbc_options(cfg: Config, table: str) -> str:
    return f"""
          'connector' = 'jdbc',
          'url' = '{cfg.serving_jdbc_url}',
          'table-name' = '{table}',
          'username' = '{cfg.serving_user}',
          'password' = '{cfg.serving_password}',
          'sink.buffer-flush.interval' = '5s',
          'sink.max-retries' = '5'"""


def configure(t_env, job_name: str) -> None:
    conf = t_env.get_config()
    conf.set("pipeline.name", job_name)
    conf.set("execution.checkpointing.interval", os.environ.get("ECOM_FLINK_CHECKPOINT_INTERVAL", "30 s"))
    conf.set("execution.checkpointing.mode", "EXACTLY_ONCE")
    conf.set("table.exec.source.idle-timeout", "30 s")
    conf.set("table.local-time-zone", "UTC")
