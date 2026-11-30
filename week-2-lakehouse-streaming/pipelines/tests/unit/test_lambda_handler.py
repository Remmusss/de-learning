import base64
import importlib.util
import json
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

HANDLER = Path(__file__).resolve().parents[2] / "lambda" / "realtime_kpi" / "handler.py"


@pytest.fixture
def handler(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("KPI_TABLE", "kpi")
    table = MagicMock()
    with patch("boto3.resource") as resource:
        resource.return_value.Table.return_value = table
        spec = importlib.util.spec_from_file_location("realtime_kpi_handler", HANDLER)
        module = importlib.util.module_from_spec(spec)
        sys.modules["realtime_kpi_handler"] = module
        spec.loader.exec_module(module)
    module.TABLE = table
    return module


def kinesis_record(event: dict, seq: str) -> dict:
    data = base64.b64encode(json.dumps(event).encode()).decode()
    return {"kinesis": {"data": data, "sequenceNumber": seq}}


def test_aggregates_per_minute(handler) -> None:
    ts = 1_764_500_000_000
    records = [
        kinesis_record({"event_ts": ts, "session_id": "s1", "event_type": "add_to_cart"}, "1"),
        kinesis_record({"event_ts": ts + 1000, "session_id": "s2", "event_type": "purchase", "price": 12.5}, "2"),
        kinesis_record({"event_ts": ts + 2000, "session_id": "s1", "event_type": "page_view"}, "3"),
    ]
    result = handler.handler({"Records": records}, None)
    assert result == {"batchItemFailures": []}
    values = handler.TABLE.update_item.call_args.kwargs["ExpressionAttributeValues"]
    assert values[":s"] == {"s1", "s2"}
    assert values[":a"] == 1
    assert values[":p"] == 1
    assert str(values[":r"]) == "12.5"


def test_bad_batch_reports_all_items_failed(handler) -> None:
    records = [{"kinesis": {"data": base64.b64encode(b"not json").decode(), "sequenceNumber": "9"}}]
    assert handler.handler({"Records": records}, None) == {"batchItemFailures": [{"itemIdentifier": "9"}]}
