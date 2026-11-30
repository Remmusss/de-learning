import json
import uuid
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from fastavro import parse_schema
from pydantic import ValidationError

from shop_api.schemas import ClickEvent
from shop_api.services import TRANSITIONS, to_currency
from shop_api.settings import Settings
from shop_api.sinks.kinesis import KinesisSink

CONTRACTS = Path(__file__).resolve().parents[3] / "contracts"


class RecordingSink:
    def __init__(self) -> None:
        self.items: list = []

    def send_batch(self, items: list) -> None:
        self.items.extend(items)

    def close(self) -> None:
        pass


def make_event(**overrides) -> dict:
    event = {
        "event_id": str(uuid.uuid4()),
        "event_type": "product_view",
        "session_id": "sess-12345678",
        "product_id": str(uuid.uuid4()),
        "price": 19.99,
        "page": "/products/x",
        "event_ts": datetime.now(UTC).isoformat(),
    }
    event.update(overrides)
    return event


def test_currency_conversion_rounds_half_up() -> None:
    assert to_currency(Decimal("10.005"), "USD") == Decimal("10.01")
    assert to_currency(Decimal("10"), "JPY") == Decimal("1510.00")


def test_terminal_states_have_no_transitions() -> None:
    assert TRANSITIONS["delivered"] == set()
    assert TRANSITIONS["cancelled"] == set()
    assert "paid" not in TRANSITIONS["shipped"]


def test_click_event_rejects_unknown_type() -> None:
    with pytest.raises(ValidationError):
        ClickEvent.model_validate(make_event(event_type="hover"))


def test_click_event_record_matches_contract() -> None:
    settings = Settings(contracts_dir=CONTRACTS)
    sink = KinesisSink.__new__(KinesisSink)
    sink._schema = parse_schema(json.loads(settings.contract("clickstream_event")))
    record = ClickEvent.model_validate(make_event()).to_record()
    entry = sink._entry("sess-12345678", record)
    assert entry["PartitionKey"] == "sess-12345678"
    assert b'"event_type":"product_view"' in entry["Data"]


def test_events_endpoint_keys_by_session(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ECOM_CONTRACTS_DIR", str(CONTRACTS))
    from shop_api.main import app
    from shop_api.settings import get_settings

    get_settings.cache_clear()
    sink = RecordingSink()
    with TestClient(app) as client:
        app.state.sink = sink
        resp = client.post("/events", json={"events": [make_event(), make_event(session_id="sess-abcdefgh")]})
    assert resp.status_code == 202
    assert resp.json() == {"accepted": 2}
    assert [key for key, _ in sink.items] == ["sess-12345678", "sess-abcdefgh"]
    assert "received_ts" in sink.items[0][1]
