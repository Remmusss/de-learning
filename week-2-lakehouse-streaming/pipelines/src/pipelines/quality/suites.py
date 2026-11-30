from __future__ import annotations

from pipelines.quality.checks import Check, accepted_values, expression, not_null, unique

EVENT_TYPES = ["page_view", "product_view", "search", "add_to_cart", "remove_from_cart", "checkout_start", "purchase"]
ORDER_STATUSES = ["pending", "paid", "shipped", "delivered", "cancelled"]
CURRENCIES = ["USD", "EUR", "GBP", "SGD", "JPY", "THB"]

SILVER_SUITES: dict[str, list[Check]] = {
    "customers": [
        not_null("customer_id", "email", "country_code"),
        unique("customer_id"),
        accepted_values("currency", CURRENCIES),
        accepted_values("loyalty_tier", ["bronze", "silver", "gold", "platinum"]),
    ],
    "addresses": [not_null("address_id", "customer_id"), unique("address_id")],
    "categories": [not_null("category_id", "name"), unique("category_id")],
    "products": [
        not_null("product_id", "sku", "price_usd"),
        unique("product_id"),
        expression("price_positive", "price_usd > 0"),
    ],
    "inventory": [unique("product_id"), expression("stock_non_negative", "quantity >= 0")],
    "orders": [
        not_null("order_id", "customer_id", "status", "currency"),
        unique("order_id"),
        accepted_values("status", ORDER_STATUSES),
        accepted_values("currency", CURRENCIES),
        expression("total_consistent", "_is_deleted OR total_amount = subtotal + shipping_fee"),
    ],
    "order_items": [
        not_null("order_item_id", "order_id", "product_id"),
        unique("order_item_id"),
        expression("quantity_positive", "_is_deleted OR quantity > 0"),
    ],
    "payments": [
        not_null("payment_id", "order_id"),
        unique("payment_id"),
        accepted_values("status", ["authorized", "captured", "failed", "refunded"]),
    ],
    "clickstream": [
        not_null("event_id", "session_id", "event_ts"),
        unique("event_id"),
        accepted_values("event_type", EVENT_TYPES),
    ],
}

CLICKSTREAM_REJECT_RULES: list[tuple[str, str]] = [
    ("missing_required", "event_id IS NULL OR session_id IS NULL OR event_ts IS NULL"),
    ("unknown_event_type", f"event_type NOT IN ({', '.join(repr(e) for e in EVENT_TYPES)})"),
    ("future_event", "event_ts > received_ts + INTERVAL 5 MINUTES"),
    ("negative_price", "price_usd < 0"),
    ("purchase_without_order", "event_type = 'purchase' AND order_id IS NULL"),
]
