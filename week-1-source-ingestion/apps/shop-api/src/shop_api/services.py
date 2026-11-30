import uuid
from decimal import ROUND_HALF_UP, Decimal

from fastapi import HTTPException, status
from sqlalchemy import select
from sqlalchemy.orm import Session

from shop_api.models import Address, Cart, Customer, Inventory, Order, OrderItem, Outbox, Payment, Product
from shop_api.settings import FX_FROM_USD

CENT = Decimal("0.01")
FREE_SHIPPING_USD = Decimal("50")
SHIPPING_FEE_USD = Decimal("4.99")

TRANSITIONS: dict[str, set[str]] = {
    "pending": {"paid", "cancelled"},
    "paid": {"shipped", "cancelled"},
    "shipped": {"delivered"},
    "delivered": set(),
    "cancelled": set(),
}


def to_currency(amount_usd: Decimal, currency: str) -> Decimal:
    return (amount_usd * FX_FROM_USD[currency]).quantize(CENT, rounding=ROUND_HALF_UP)


def emit(session: Session, order: Order, event_type: str) -> None:
    session.add(
        Outbox(
            aggregatetype="order",
            aggregateid=str(order.order_id),
            type=event_type,
            payload={
                "order_id": str(order.order_id),
                "customer_id": str(order.customer_id),
                "status": order.status,
                "currency": order.currency,
                "total_amount": str(order.total_amount),
                "items": [
                    {"product_id": str(i.product_id), "quantity": i.quantity, "unit_price": str(i.unit_price)}
                    for i in order.items
                ],
            },
        )
    )


def checkout(session: Session, cart_id: uuid.UUID, customer_id: uuid.UUID) -> Order:
    with session.begin():
        cart = session.get(Cart, cart_id, with_for_update=True)
        if cart is None or cart.status != "open":
            raise HTTPException(status.HTTP_409_CONFLICT, "cart is not open")
        if not cart.items:
            raise HTTPException(status.HTTP_422_UNPROCESSABLE_ENTITY, "cart is empty")
        customer = session.get(Customer, customer_id)
        if customer is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "customer not found")

        wanted = {item.product_id: item.quantity for item in cart.items}
        stock_rows = session.execute(
            select(Inventory, Product.price_usd)
            .join(Product, Product.product_id == Inventory.product_id)
            .where(Inventory.product_id.in_(wanted), Product.is_active)
            .order_by(Inventory.product_id)
            .with_for_update(of=Inventory)
        ).all()
        if len(stock_rows) != len(wanted):
            raise HTTPException(status.HTTP_409_CONFLICT, "product unavailable")

        subtotal_usd = Decimal(0)
        order = Order(customer_id=customer_id, cart_id=cart_id, currency=customer.currency, status="pending")
        for inventory, price_usd in stock_rows:
            qty = wanted[inventory.product_id]
            if inventory.quantity < qty:
                raise HTTPException(status.HTTP_409_CONFLICT, f"insufficient stock for {inventory.product_id}")
            inventory.quantity -= qty
            subtotal_usd += price_usd * qty
            order.items.append(
                OrderItem(
                    product_id=inventory.product_id,
                    quantity=qty,
                    unit_price=to_currency(price_usd, customer.currency),
                )
            )

        shipping_usd = Decimal(0) if subtotal_usd >= FREE_SHIPPING_USD else SHIPPING_FEE_USD
        order.subtotal = sum((i.unit_price * i.quantity for i in order.items), Decimal(0))
        order.shipping_fee = to_currency(shipping_usd, customer.currency)
        order.total_amount = order.subtotal + order.shipping_fee
        order.shipping_address_id = session.scalar(
            select(Address.address_id).where(Address.customer_id == customer_id, Address.is_default)
        )
        cart.status = "converted"
        cart.customer_id = customer_id
        session.add(order)
        session.flush()
        emit(session, order, "order_created")
    return order


def transition(
    session: Session, order_id: uuid.UUID, target: str, method: str | None = None, succeed: bool = True
) -> Order:
    with session.begin():
        order = session.get(Order, order_id, with_for_update=True)
        if order is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "order not found")
        if target not in TRANSITIONS[order.status]:
            raise HTTPException(status.HTTP_409_CONFLICT, f"cannot move {order.status} -> {target}")

        if target == "paid":
            session.add(
                Payment(
                    order_id=order.order_id,
                    method=method or "card",
                    status="captured" if succeed else "failed",
                    amount=order.total_amount,
                    currency=order.currency,
                )
            )
            if not succeed:
                return order
        if target == "cancelled":
            restock = {i.product_id: i.quantity for i in order.items}
            for inventory in session.scalars(
                select(Inventory)
                .where(Inventory.product_id.in_(restock))
                .order_by(Inventory.product_id)
                .with_for_update()
            ):
                inventory.quantity += restock[inventory.product_id]
            if order.status == "paid":
                session.add(
                    Payment(
                        order_id=order.order_id,
                        method=method or "card",
                        status="refunded",
                        amount=order.total_amount,
                        currency=order.currency,
                    )
                )
        order.status = target
        session.flush()
        emit(session, order, f"order_{target}")
    return order
