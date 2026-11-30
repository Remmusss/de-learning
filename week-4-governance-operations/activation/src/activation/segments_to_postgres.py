from __future__ import annotations

import argparse
import logging
import os
import time
from datetime import datetime, timezone
from typing import Any

from pipelines.common.config import Config

log = logging.getLogger(__name__)

QUERY = """
SELECT customer_id, segment, recency_days, frequency, monetary_usd,
       array_join(recommended_product_ids, ',') AS recommended_product_ids
FROM {schema}.mart_customer_segments
"""

UPSERT = """
INSERT INTO serving.customer_segments
  (customer_id, segment, recency_days, frequency, monetary_usd, recommended_product_ids, refreshed_at)
VALUES (%s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (customer_id) DO UPDATE SET
  segment = EXCLUDED.segment,
  recency_days = EXCLUDED.recency_days,
  frequency = EXCLUDED.frequency,
  monetary_usd = EXCLUDED.monetary_usd,
  recommended_product_ids = EXCLUDED.recommended_product_ids,
  refreshed_at = EXCLUDED.refreshed_at
WHERE (serving.customer_segments.segment, serving.customer_segments.recommended_product_ids)
  IS DISTINCT FROM (EXCLUDED.segment, EXCLUDED.recommended_product_ids)
"""


def read_trino(cfg: Config) -> list[dict[str, Any]]:
    import trino

    with trino.dbapi.connect(
        host=os.environ.get("ECOM_TRINO_HOST", "localhost"),
        port=int(os.environ.get("ECOM_TRINO_PORT", "8080")),
        user="reverse-etl",
        catalog="lake",
    ) as conn:
        cur = conn.cursor()
        cur.execute(QUERY.format(schema=cfg.ns("marts")))
        cols = [c[0] for c in cur.description]
        return [dict(zip(cols, row)) for row in cur.fetchall()]


def read_athena(cfg: Config) -> list[dict[str, Any]]:
    import boto3

    athena = boto3.client("athena", region_name=cfg.aws_region)
    qid = athena.start_query_execution(
        QueryString=QUERY.format(schema=cfg.ns("marts")),
        WorkGroup=os.environ.get("ECOM_ATHENA_WORKGROUP", cfg.project),
    )["QueryExecutionId"]
    while True:
        status = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
        if status["State"] in {"SUCCEEDED", "FAILED", "CANCELLED"}:
            break
        time.sleep(1)
    if status["State"] != "SUCCEEDED":
        raise RuntimeError(status.get("StateChangeReason", status["State"]))
    rows: list[dict[str, Any]] = []
    header: list[str] = []
    for page in athena.get_paginator("get_query_results").paginate(QueryExecutionId=qid):
        for row in page["ResultSet"]["Rows"]:
            values = [c.get("VarCharValue") for c in row["Data"]]
            if not header:
                header = values
                continue
            rows.append(dict(zip(header, values)))
    return rows


def serving_dsn() -> str:
    return os.environ.get("ECOM_SERVING_DSN", "postgresql://shop:shop@localhost:5432/shop")


def sync(rows: list[dict[str, Any]], dsn: str) -> tuple[int, int]:
    import psycopg

    refreshed_at = datetime.now(timezone.utc)
    params = [
        (
            r["customer_id"],
            r["segment"],
            int(r["recency_days"]),
            int(r["frequency"]),
            r["monetary_usd"],
            [p for p in (r["recommended_product_ids"] or "").split(",") if p],
            refreshed_at,
        )
        for r in rows
    ]
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.executemany(UPSERT, params)
        cur.execute(
            "DELETE FROM serving.customer_segments WHERE NOT (customer_id = ANY(%s::uuid[]))",
            ([r["customer_id"] for r in rows],),
        )
        deleted = cur.rowcount
    return len(params), deleted


def main(argv: list[str] | None = None) -> None:
    argparse.ArgumentParser(prog="segments_to_postgres").parse_args(argv)
    cfg = Config()
    rows = read_athena(cfg) if cfg.is_aws else read_trino(cfg)
    if not rows:
        log.warning("mart_customer_segments is empty, skipping sync to avoid wiping serving table")
        return
    upserted, deleted = sync(rows, serving_dsn())
    log.info("synced %d segments, removed %d stale rows", upserted, deleted)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    main()
