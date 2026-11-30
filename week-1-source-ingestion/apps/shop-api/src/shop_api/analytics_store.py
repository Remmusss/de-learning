import json
import time
from collections.abc import Callable
from datetime import datetime
from typing import Any, Protocol

import boto3
from redis import Redis
from sqlalchemy import select
from sqlalchemy.orm import Session

from shop_api.models import Kpi1m
from shop_api.settings import Env, Settings


class Warehouse(Protocol):
    def query(self, sql: str) -> list[dict[str, Any]]: ...


class TrinoWarehouse:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings

    def query(self, sql: str) -> list[dict[str, Any]]:
        import trino

        with trino.dbapi.connect(
            host=self.settings.trino_host,
            port=self.settings.trino_port,
            user="shop-api",
            catalog=self.settings.trino_catalog,
            schema=self.settings.marts_schema,
        ) as conn:
            cur = conn.cursor()
            cur.execute(sql)
            cols = [c[0] for c in cur.description]
            return [dict(zip(cols, row, strict=True)) for row in cur.fetchall()]


class AthenaWarehouse:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.client = boto3.client("athena", region_name=settings.aws_region)

    def query(self, sql: str) -> list[dict[str, Any]]:
        qid = self.client.start_query_execution(
            QueryString=sql,
            QueryExecutionContext={"Database": self.settings.athena_database},
            WorkGroup=self.settings.athena_workgroup,
        )["QueryExecutionId"]
        while True:
            state = self.client.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
            if state["State"] in {"SUCCEEDED", "FAILED", "CANCELLED"}:
                break
            time.sleep(0.5)
        if state["State"] != "SUCCEEDED":
            raise RuntimeError(state.get("StateChangeReason", state["State"]))
        rows = self.client.get_query_results(QueryExecutionId=qid)["ResultSet"]["Rows"]
        header = [c["VarCharValue"] for c in rows[0]["Data"]]
        return [dict(zip(header, (c.get("VarCharValue") for c in r["Data"]), strict=True)) for r in rows[1:]]


def build_warehouse(settings: Settings) -> Warehouse:
    return AthenaWarehouse(settings) if settings.env is Env.AWS else TrinoWarehouse(settings)


def realtime_kpis(settings: Settings, db: Session, minutes: int) -> list[dict[str, Any]]:
    if settings.env is Env.AWS:
        table = boto3.resource("dynamodb", region_name=settings.aws_region).Table(settings.realtime_table)
        items = table.query(
            KeyConditionExpression="pk = :pk",
            ExpressionAttributeValues={":pk": "kpi_1m"},
            ScanIndexForward=False,
            Limit=minutes,
        )["Items"]
        return [
            {
                "window_start": datetime.fromisoformat(i["sk"]),
                "active_sessions": len(i.get("sessions", ())),
                "add_to_cart": int(i.get("add_to_cart", 0)),
                "purchases": int(i.get("purchases", 0)),
                "revenue": float(i.get("revenue", 0)),
            }
            for i in reversed(items)
        ]
    rows = db.scalars(select(Kpi1m).order_by(Kpi1m.window_start.desc()).limit(minutes)).all()
    return [
        {
            "window_start": r.window_start,
            "active_sessions": r.active_sessions,
            "add_to_cart": r.add_to_cart,
            "purchases": r.purchases,
            "revenue": float(r.revenue),
        }
        for r in reversed(rows)
    ]


class Cache:
    def __init__(self, url: str | None) -> None:
        self.redis = Redis.from_url(url) if url else None

    def get_or_set(self, key: str, ttl: int, loader: Callable[[], Any]) -> Any:
        if self.redis is None:
            return loader()
        cached = self.redis.get(key)
        if cached is not None:
            return json.loads(cached)
        value = loader()
        self.redis.setex(key, ttl, json.dumps(value, default=str))
        return value
