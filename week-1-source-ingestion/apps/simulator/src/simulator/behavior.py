import random
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

COUNTRIES = ["US", "US", "US", "DE", "FR", "GB", "SG", "SG", "JP", "TH"]
REFERRERS = [None, "https://google.com", "https://facebook.com", "https://newsletter.shop", "https://tiktok.com"]


def zipf_weights(n: int, s: float = 1.1) -> list[float]:
    return [1 / (rank**s) for rank in range(1, n + 1)]


@dataclass
class Funnel:
    view_product: float = 0.85
    add_to_cart: float = 0.35
    checkout: float = 0.55
    pay: float = 0.9
    payment_fails: float = 0.05
    cancel_after_pay: float = 0.04
    duplicate_event: float = 0.01
    late_event: float = 0.02
    max_late_s: int = 300


@dataclass
class Session:
    session_id: str
    rng: random.Random
    funnel: Funnel
    user_id: str | None = None
    events: list[dict[str, Any]] = field(default_factory=list)

    def track(self, event_type: str, page: str, **fields: Any) -> None:
        ts = datetime.now(UTC)
        if self.rng.random() < self.funnel.late_event:
            ts -= timedelta(seconds=self.rng.randint(30, self.funnel.max_late_s))
        event = {
            "event_id": str(uuid.uuid4()),
            "event_type": event_type,
            "session_id": self.session_id,
            "user_id": self.user_id,
            "page": page,
            "referrer": self.rng.choice(REFERRERS),
            "user_agent": "simulator/1.0",
            "event_ts": ts.isoformat(),
            **fields,
        }
        self.events.append(event)
        if self.rng.random() < self.funnel.duplicate_event:
            self.events.append(dict(event))

    def drain(self) -> list[dict[str, Any]]:
        out, self.events = self.events, []
        return out


def new_session(rng: random.Random, funnel: Funnel) -> Session:
    return Session(session_id=f"sim-{uuid.uuid4().hex[:16]}", rng=rng, funnel=funnel)


def pick_products(rng: random.Random, products: list[dict], weights: list[float], k: int) -> list[dict]:
    return list({p["product_id"]: p for p in rng.choices(products, weights=weights, k=k)}.values())
