import random

from simulator.behavior import Funnel, new_session, pick_products, zipf_weights


def test_zipf_weights_are_decreasing() -> None:
    weights = zipf_weights(5)
    assert weights == sorted(weights, reverse=True)
    assert weights[0] == 1


def test_pick_products_is_deduplicated() -> None:
    products = [{"product_id": str(i)} for i in range(3)]
    picked = pick_products(random.Random(1), products, [100, 1, 1], k=20)
    assert len({p["product_id"] for p in picked}) == len(picked)


def test_duplicates_and_late_events_are_injected() -> None:
    funnel = Funnel(duplicate_event=1.0, late_event=1.0, max_late_s=60)
    session = new_session(random.Random(7), funnel)
    session.track("page_view", "/")
    events = session.drain()
    assert len(events) == 2
    assert events[0]["event_id"] == events[1]["event_id"]
    assert session.drain() == []
