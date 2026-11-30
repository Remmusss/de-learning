from __future__ import annotations

import argparse
import json
import urllib.request
from datetime import date, datetime, timedelta, timezone

from pipelines.common.config import Config
from pipelines.common.iceberg import insert_values
from pipelines.common.spark import get_spark
from pipelines.common.tables import bronze_ddl

API = "https://api.frankfurter.dev/v1"
BASE = "USD"
SYMBOLS = ("EUR", "GBP", "SGD", "JPY", "THB")


def fetch(start: date, end: date) -> dict:
    url = f"{API}/{start.isoformat()}..{end.isoformat()}?base={BASE}&symbols={','.join(SYMBOLS)}"
    req = urllib.request.Request(url, headers={"User-Agent": "ecom-dp-fx/1.0"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.load(resp)


def to_rows(payload: dict, ingested_at: datetime) -> list[tuple]:
    rows = []
    for day, rates in sorted(payload.get("rates", {}).items()):
        rate_date = date.fromisoformat(day)
        rows.append((rate_date, BASE, BASE, 1.0, ingested_at))
        rows.extend((rate_date, BASE, cur, float(rate), ingested_at) for cur, rate in sorted(rates.items()))
    return rows


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="fx_rates")
    yesterday = date.today() - timedelta(days=1)
    parser.add_argument("--start", type=date.fromisoformat, default=yesterday)
    parser.add_argument("--end", type=date.fromisoformat, default=yesterday)
    args = parser.parse_args(argv)

    rows = to_rows(fetch(args.start, args.end), datetime.now(timezone.utc).replace(tzinfo=None))
    if not rows:
        print(f"no rates published between {args.start} and {args.end}")
        return

    cfg = Config()
    spark = get_spark("fx_rates", cfg)
    for statement in bronze_ddl(cfg):
        spark.sql(statement)
    schema = "rate_date date, base_currency string, currency string, rate double, ingested_at timestamp"
    spark.createDataFrame(rows, schema).createOrReplaceTempView("fx_batch")
    spark.sql(f"""
        MERGE INTO {cfg.table("bronze", "fx_rates")} t
        USING fx_batch s
        ON t.rate_date = s.rate_date AND t.currency = s.currency
        WHEN MATCHED THEN UPDATE SET rate = s.rate, ingested_at = s.ingested_at
        WHEN NOT MATCHED THEN {insert_values(["rate_date", "base_currency", "currency", "rate", "ingested_at"])}
    """)
    print(f"merged {len(rows)} fx rows for {args.start}..{args.end}")
