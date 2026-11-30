from __future__ import annotations

from dataclasses import dataclass, field

from pipelines.common.config import Config

CDC_META = {
    "_op": "string",
    "_seq": "bigint",
    "_is_deleted": "boolean",
    "_source_ts": "timestamp",
    "_ingested_at": "timestamp",
}


@dataclass(frozen=True)
class SourceTable:
    name: str
    keys: tuple[str, ...]
    columns: dict[str, str]
    partition: str | None = None
    merge_on_read: bool = False
    pii: tuple[str, ...] = field(default_factory=tuple)


SOURCE_TABLES: dict[str, SourceTable] = {
    t.name: t
    for t in (
        SourceTable(
            "customers",
            ("customer_id",),
            {
                "customer_id": "string",
                "email": "string",
                "full_name": "string",
                "phone": "string",
                "country_code": "string",
                "currency": "string",
                "loyalty_tier": "string",
                "marketing_opt_in": "boolean",
                "created_at": "timestamp",
                "updated_at": "timestamp",
            },
            partition="bucket(8, customer_id)",
            pii=("email", "full_name", "phone"),
        ),
        SourceTable(
            "addresses",
            ("address_id",),
            {
                "address_id": "bigint",
                "customer_id": "string",
                "line1": "string",
                "city": "string",
                "postal_code": "string",
                "country_code": "string",
                "is_default": "boolean",
                "created_at": "timestamp",
                "updated_at": "timestamp",
            },
            pii=("line1", "postal_code"),
        ),
        SourceTable(
            "categories",
            ("category_id",),
            {"category_id": "int", "name": "string", "parent_id": "int"},
        ),
        SourceTable(
            "products",
            ("product_id",),
            {
                "product_id": "string",
                "sku": "string",
                "name": "string",
                "description": "string",
                "category_id": "int",
                "price_usd": "decimal(12,2)",
                "is_active": "boolean",
                "created_at": "timestamp",
                "updated_at": "timestamp",
            },
        ),
        SourceTable(
            "inventory",
            ("product_id",),
            {"product_id": "string", "quantity": "int", "updated_at": "timestamp"},
            merge_on_read=True,
        ),
        SourceTable(
            "orders",
            ("order_id",),
            {
                "order_id": "string",
                "customer_id": "string",
                "cart_id": "string",
                "status": "string",
                "currency": "string",
                "subtotal": "decimal(14,2)",
                "shipping_fee": "decimal(14,2)",
                "total_amount": "decimal(14,2)",
                "shipping_address_id": "bigint",
                "created_at": "timestamp",
                "updated_at": "timestamp",
            },
            partition="bucket(8, order_id)",
            merge_on_read=True,
        ),
        SourceTable(
            "order_items",
            ("order_item_id",),
            {
                "order_item_id": "bigint",
                "order_id": "string",
                "product_id": "string",
                "quantity": "int",
                "unit_price": "decimal(12,2)",
                "created_at": "timestamp",
                "updated_at": "timestamp",
            },
            partition="bucket(8, order_item_id)",
        ),
        SourceTable(
            "payments",
            ("payment_id",),
            {
                "payment_id": "string",
                "order_id": "string",
                "method": "string",
                "status": "string",
                "amount": "decimal(14,2)",
                "currency": "string",
                "created_at": "timestamp",
                "updated_at": "timestamp",
            },
            partition="bucket(8, payment_id)",
        ),
    )
}

CLICKSTREAM_SILVER_COLUMNS = {
    "event_id": "string",
    "event_type": "string",
    "session_id": "string",
    "user_id": "string",
    "product_id": "string",
    "order_id": "string",
    "price_usd": "double",
    "quantity": "int",
    "page": "string",
    "referrer": "string",
    "user_agent": "string",
    "event_ts": "timestamp",
    "received_ts": "timestamp",
    "event_date": "date",
    "is_late": "boolean",
}

V2_PROPS = "'format-version'='2', 'write.parquet.compression-codec'='zstd'"
MOR_PROPS = (
    "'write.delete.mode'='merge-on-read', 'write.update.mode'='merge-on-read', 'write.merge.mode'='merge-on-read'"
)


def _columns_ddl(columns: dict[str, str]) -> str:
    return ",\n  ".join(f"{name} {dtype}" for name, dtype in columns.items())


def bronze_ddl(cfg: Config) -> list[str]:
    bronze = cfg.ns("bronze")
    statements = [
        f"CREATE NAMESPACE IF NOT EXISTS lake.{bronze}",
        f"""CREATE TABLE IF NOT EXISTS lake.{bronze}.cdc_events (
  source_table string,
  op string,
  seq bigint,
  source_ts timestamp,
  key_json string,
  row_json string,
  ingested_at timestamp
) USING iceberg
PARTITIONED BY (source_table, days(ingested_at))
TBLPROPERTIES ({V2_PROPS})""",
        f"""CREATE TABLE IF NOT EXISTS lake.{bronze}.fx_rates (
  rate_date date,
  base_currency string,
  currency string,
  rate double,
  ingested_at timestamp
) USING iceberg
TBLPROPERTIES ({V2_PROPS})""",
    ]
    if not cfg.is_aws:
        statements += [
            f"""CREATE TABLE IF NOT EXISTS lake.{bronze}.clickstream (
  event_id string, event_type string, session_id string, user_id string, product_id string,
  order_id string, price double, quantity int, page string, referrer string, user_agent string,
  event_ts bigint, received_ts bigint, kafka_partition int, kafka_offset bigint, ingested_at timestamp
) USING iceberg
PARTITIONED BY (days(ingested_at))
TBLPROPERTIES ({V2_PROPS})""",
            f"""CREATE TABLE IF NOT EXISTS lake.{bronze}.clickstream_dlq (
  raw_value binary, kafka_partition int, kafka_offset bigint, ingested_at timestamp
) USING iceberg
TBLPROPERTIES ({V2_PROPS})""",
        ]
    return statements


def silver_ddl(cfg: Config) -> list[str]:
    silver = cfg.ns("silver")
    statements = [f"CREATE NAMESPACE IF NOT EXISTS lake.{silver}"]
    for spec in SOURCE_TABLES.values():
        props = V2_PROPS + (", " + MOR_PROPS if spec.merge_on_read else "")
        partition = f"\nPARTITIONED BY ({spec.partition})" if spec.partition else ""
        statements.append(
            f"CREATE TABLE IF NOT EXISTS lake.{silver}.{spec.name} (\n  "
            f"{_columns_ddl({**spec.columns, **CDC_META})}\n) USING iceberg{partition}\n"
            f"TBLPROPERTIES ({props})"
        )
    for name in ("clickstream", "clickstream_quarantine"):
        extra = {"reject_reason": "string"} if name.endswith("quarantine") else {}
        statements.append(
            f"CREATE TABLE IF NOT EXISTS lake.{silver}.{name} (\n  "
            f"{_columns_ddl({**CLICKSTREAM_SILVER_COLUMNS, **extra})}\n) USING iceberg\n"
            f"PARTITIONED BY (days(event_ts))\nTBLPROPERTIES ({V2_PROPS})"
        )
    statements.append(f"ALTER TABLE lake.{silver}.clickstream WRITE ORDERED BY session_id, event_ts")
    return statements
