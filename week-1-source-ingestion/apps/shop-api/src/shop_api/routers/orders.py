import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy import select
from sqlalchemy.orm import Session

from shop_api import services
from shop_api.db import get_session
from shop_api.models import Order
from shop_api.schemas import CheckoutIn, OrderOut, PaymentIn

router = APIRouter(prefix="/orders", tags=["orders"])
DB = Annotated[Session, Depends(get_session)]


@router.post("", response_model=OrderOut, status_code=status.HTTP_201_CREATED)
def checkout(body: CheckoutIn, db: DB) -> Order:
    return services.checkout(db, body.cart_id, body.customer_id)


@router.get("/{order_id}", response_model=OrderOut)
def get_order(order_id: uuid.UUID, db: DB) -> Order:
    order = db.get(Order, order_id)
    if order is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "order not found")
    return order


@router.get("", response_model=list[OrderOut])
def list_orders(customer_id: uuid.UUID, db: DB) -> list[Order]:
    stmt = select(Order).where(Order.customer_id == customer_id).order_by(Order.created_at.desc()).limit(50)
    return list(db.scalars(stmt))


@router.post("/{order_id}/pay", response_model=OrderOut)
def pay(order_id: uuid.UUID, body: PaymentIn, db: DB) -> Order:
    return services.transition(db, order_id, "paid", method=body.method, succeed=body.succeed)


@router.post("/{order_id}/ship", response_model=OrderOut)
def ship(order_id: uuid.UUID, db: DB) -> Order:
    return services.transition(db, order_id, "shipped")


@router.post("/{order_id}/deliver", response_model=OrderOut)
def deliver(order_id: uuid.UUID, db: DB) -> Order:
    return services.transition(db, order_id, "delivered")


@router.post("/{order_id}/cancel", response_model=OrderOut)
def cancel(order_id: uuid.UUID, db: DB) -> Order:
    return services.transition(db, order_id, "cancelled")
