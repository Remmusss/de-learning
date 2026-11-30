from datetime import date, datetime

import pytest

from pipelines.common.config import Config
from pipelines.common.tables import SOURCE_TABLES, bronze_ddl, silver_ddl
from pipelines.ingestion.fx_rates import to_rows
from pipelines.maintenance.compact import procedures
from pipelines.quality.checks import accepted_values, build_query, min_rows, not_null, unique
from pipelines.transforms.silver_cdc import merge_sql


def test_namespaces_follow_environment() -> None:
    assert Config(env="local").table("silver", "orders") == "lake.silver.orders"
    assert Config(env="aws", project="ecom-dp").table("silver", "orders") == "lake.ecom_dp_silver.orders"


def test_clickstream_bronze_only_created_locally() -> None:
    assert any("clickstream" in s for s in bronze_ddl(Config(env="local")))
    assert not any("clickstream" in s for s in bronze_ddl(Config(env="aws")))


@pytest.mark.parametrize("name", list(SOURCE_TABLES))
def test_silver_tables_have_cdc_metadata(name: str) -> None:
    ddl = next(s for s in silver_ddl(Config()) if f"lake.silver.{name} (" in s)
    for column in ("_op string", "_seq bigint", "_is_deleted boolean"):
        assert column in ddl


def test_merge_only_applies_newer_changes() -> None:
    sql = merge_sql("lake.silver.orders", SOURCE_TABLES["orders"], "changes")
    assert "ON t.order_id = s.order_id" in sql
    assert "WHEN MATCHED AND s._seq > t._seq THEN UPDATE SET" in sql
    assert "t._is_deleted = s._is_deleted" in sql
    assert "*" not in sql


def test_quality_query_is_single_scan() -> None:
    query = build_query("t", [not_null("a", "b"), unique("a"), accepted_values("c", ["x"]), min_rows(10)], "d > 1")
    assert query.count("FROM t") == 1
    assert "COUNT(DISTINCT struct(a))" in query
    assert query.endswith("WHERE d > 1")


def test_fx_rows_include_base_currency() -> None:
    payload = {"rates": {"2026-11-27": {"EUR": 0.9, "SGD": 1.3}}}
    rows = to_rows(payload, datetime(2026, 11, 28))
    assert [(r[0], r[2], r[3]) for r in rows] == [
        (date(2026, 11, 27), "USD", 1.0),
        (date(2026, 11, 27), "EUR", 0.9),
        (date(2026, 11, 27), "SGD", 1.3),
    ]


def test_compaction_sorts_clickstream() -> None:
    statements = procedures("lake.silver.clickstream", "clickstream", 3)
    assert "strategy => 'sort'" in statements[0]
    assert "table => 'silver.clickstream'" in statements[0]
    assert any("expire_snapshots" in s for s in statements)
