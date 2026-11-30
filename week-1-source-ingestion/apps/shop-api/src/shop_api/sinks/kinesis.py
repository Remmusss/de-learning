import json
import logging
from datetime import datetime
from typing import Any

import boto3
from fastavro import parse_schema
from fastavro.validation import validate

from shop_api.sinks.base import Keyed

log = logging.getLogger(__name__)

MAX_BATCH = 500
MAX_ATTEMPTS = 3


def _json_default(value: Any) -> Any:
    if isinstance(value, datetime):
        return int(value.timestamp() * 1000)
    return str(value)


class KinesisSink:
    def __init__(self, stream_name: str, region: str, schema: str) -> None:
        self.stream_name = stream_name
        self._schema = parse_schema(json.loads(schema))
        self._client = boto3.client("kinesis", region_name=region)

    def _entry(self, key: str, record: dict[str, Any]) -> dict[str, Any]:
        validate(record, self._schema, raise_errors=True)
        data = json.dumps(record, default=_json_default, separators=(",", ":")).encode()
        return {"Data": data + b"\n", "PartitionKey": key}

    def send_batch(self, items: list[Keyed]) -> None:
        entries = [self._entry(key, record) for key, record in items]
        for start in range(0, len(entries), MAX_BATCH):
            self._put(entries[start : start + MAX_BATCH])

    def _put(self, pending: list[dict[str, Any]]) -> None:
        for _ in range(MAX_ATTEMPTS):
            resp = self._client.put_records(StreamName=self.stream_name, Records=pending)
            if resp["FailedRecordCount"] == 0:
                return
            pending = [rec for rec, res in zip(pending, resp["Records"], strict=True) if "ErrorCode" in res]
        raise RuntimeError(f"{len(pending)} records failed after {MAX_ATTEMPTS} attempts")

    def close(self) -> None:
        self._client.close()
