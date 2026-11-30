from __future__ import annotations

import argparse
import logging

from pipelines.common.config import Config
from pipelines.common.iceberg import identifier
from pipelines.common.spark import get_spark

log = logging.getLogger(__name__)

SORTED_TABLES = {"clickstream": "session_id, event_ts"}


def procedures(table: str, name: str, retain_days: int) -> list[str]:
    ident = identifier(table)
    rewrite = (
        f"CALL lake.system.rewrite_data_files(table => '{ident}', strategy => 'sort', "
        f"sort_order => '{SORTED_TABLES[name]}', options => map('min-input-files', '5'))"
        if name in SORTED_TABLES
        else f"CALL lake.system.rewrite_data_files(table => '{ident}', options => map('min-input-files', '5'))"
    )
    return [
        rewrite,
        f"CALL lake.system.rewrite_position_delete_files(table => '{ident}')",
        f"CALL lake.system.rewrite_manifests(table => '{ident}')",
        f"CALL lake.system.expire_snapshots(table => '{ident}', "
        f"older_than => current_timestamp() - INTERVAL {retain_days} DAYS, retain_last => 10)",
    ]


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="compact")
    parser.add_argument("--layers", nargs="+", default=["bronze", "silver"])
    parser.add_argument("--retain-days", type=int, default=3)
    args = parser.parse_args(argv)
    cfg = Config()
    spark = get_spark("table_maintenance", cfg)
    for layer in args.layers:
        namespace = cfg.ns(layer)
        for row in spark.sql(f"SHOW TABLES IN lake.{namespace}").collect():
            table = f"lake.{namespace}.{row['tableName']}"
            for statement in procedures(table, row["tableName"], args.retain_days):
                result = spark.sql(statement).collect()
                log.info("%s -> %s", statement.split("(")[0], result[0].asDict() if result else {})
