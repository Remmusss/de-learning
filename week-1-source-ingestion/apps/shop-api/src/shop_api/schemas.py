import uuid
from datetime import UTC, datetime
from decimal import Decimal
from typing import Literal

from pydantic import BaseModel, ConfigDict, EmailStr, Field

EventType = Literal[
    "page_view",
    "product_view",
    "search",
    "add_to_cart",
    "remove_from_cart",
    "checkout_start",
    "purchase",
]
LoyaltyTier = Literal["bronze", "silver", "gold", "platinum"]
PaymentMethod = Literal["card", "wallet", "cod", "bank_transfer"]


class ORM(BaseModel):
    model_config = ConfigDict(from_attributes=True)


class CategoryOut(ORM):
    category_id: int
    name: str
    parent_id: int | None


class ProductOut(ORM):
    product_id: uuid.UUID
    sku: str
    name: str
    description: str | None
    category_id: int
    price_usd: Decimal


class ProductDetail(ProductOut):
    stock: int


class AddressIn(BaseModel):
    line1: str
    city: str
    postal_code: str | None = None
    country_code: str = Field(min_length=2, max_length=2)


class CustomerIn(BaseModel):
    email: EmailStr
    full_name: str = Field(min_length=1)
    phone: str | None = None
    country_code: str = Field(min_length=2, max_length=2)
    marketing_opt_in: bool = False
    address: AddressIn


class CustomerPatch(BaseModel):
    full_name: str | None = None
    phone: str | None = None
    country_code: str | None = Field(default=None, min_length=2, max_length=2)
    loyalty_tier: LoyaltyTier | None = None
    marketing_opt_in: bool | None = None


class CustomerOut(ORM):
    customer_id: uuid.UUID
    email: str
    full_name: str
    country_code: str
    currency: str
    loyalty_tier: str
    marketing_opt_in: bool


class CartIn(BaseModel):
    session_id: str
    customer_id: uuid.UUID | None = None


class CartItemIn(BaseModel):
    product_id: uuid.UUID
    quantity: int = Field(gt=0, le=20)


class CartItemOut(ORM):
    product_id: uuid.UUID
    quantity: int


class CartOut(ORM):
    cart_id: uuid.UUID
    session_id: str
    customer_id: uuid.UUID | None
    status: str
    items: list[CartItemOut]


class CheckoutIn(BaseModel):
    cart_id: uuid.UUID
    customer_id: uuid.UUID


class PaymentIn(BaseModel):
    method: PaymentMethod
    succeed: bool = True


class OrderItemOut(ORM):
    product_id: uuid.UUID
    quantity: int
    unit_price: Decimal


class OrderOut(ORM):
    order_id: uuid.UUID
    customer_id: uuid.UUID
    status: str
    currency: str
    subtotal: Decimal
    shipping_fee: Decimal
    total_amount: Decimal
    created_at: datetime
    items: list[OrderItemOut]


class ClickEvent(BaseModel):
    event_id: uuid.UUID
    event_type: EventType
    session_id: str = Field(min_length=8, max_length=64)
    user_id: str | None = None
    product_id: str | None = None
    order_id: str | None = None
    price: float | None = Field(default=None, ge=0)
    quantity: int | None = Field(default=None, gt=0)
    page: str
    referrer: str | None = None
    user_agent: str | None = None
    event_ts: datetime

    def to_record(self) -> dict:
        record = self.model_dump()
        record["event_id"] = str(self.event_id)
        record["received_ts"] = datetime.now(UTC)
        return record


class EventBatch(BaseModel):
    events: list[ClickEvent] = Field(min_length=1, max_length=500)


class EventAck(BaseModel):
    accepted: int


class KpiPoint(BaseModel):
    window_start: datetime
    active_sessions: int
    add_to_cart: int
    purchases: int
    revenue: float


class DailySales(BaseModel):
    date_day: str
    orders: int
    revenue_usd: float
    avg_order_value_usd: float


class Recommendation(BaseModel):
    customer_id: uuid.UUID
    segment: str
    products: list[ProductOut]
