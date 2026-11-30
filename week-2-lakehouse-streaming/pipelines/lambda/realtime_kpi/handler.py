import base64
import json
import os
from collections import defaultdict
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import boto3

TABLE = boto3.resource("dynamodb").Table(os.environ["KPI_TABLE"])
TTL_SECONDS = int(os.environ.get("KPI_TTL_SECONDS", str(7 * 24 * 3600)))


def minute_bucket(event_ts_ms: int) -> str:
    ts = datetime.fromtimestamp(event_ts_ms / 1000, tz=UTC)
    return ts.replace(second=0, microsecond=0).isoformat()


def aggregate(records: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    buckets: dict[str, dict[str, Any]] = defaultdict(
        lambda: {"sessions": set(), "add_to_cart": 0, "purchases": 0, "revenue": Decimal(0)}
    )
    for record in records:
        event = json.loads(base64.b64decode(record["kinesis"]["data"]))
        bucket = buckets[minute_bucket(event["event_ts"])]
        bucket["sessions"].add(event["session_id"])
        if event["event_type"] == "add_to_cart":
            bucket["add_to_cart"] += 1
        elif event["event_type"] == "purchase":
            bucket["purchases"] += 1
            bucket["revenue"] += Decimal(str(event.get("price") or 0))
    return buckets


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    try:
        buckets = aggregate(event["Records"])
    except (KeyError, ValueError) as exc:
        print(json.dumps({"level": "error", "msg": "bad batch", "error": str(exc)}))
        return {"batchItemFailures": [{"itemIdentifier": r["kinesis"]["sequenceNumber"]} for r in event["Records"]]}

    expires_at = int(datetime.now(UTC).timestamp()) + TTL_SECONDS
    for minute, agg in buckets.items():
        TABLE.update_item(
            Key={"pk": "kpi_1m", "sk": minute},
            UpdateExpression="ADD sessions :s, add_to_cart :a, purchases :p, revenue :r SET expires_at = :e",
            ExpressionAttributeValues={
                ":s": agg["sessions"],
                ":a": agg["add_to_cart"],
                ":p": agg["purchases"],
                ":r": agg["revenue"],
                ":e": expires_at,
            },
        )
    return {"batchItemFailures": []}
