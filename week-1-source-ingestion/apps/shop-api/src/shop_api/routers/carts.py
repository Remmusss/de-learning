import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from shop_api.db import get_session
from shop_api.models import Cart, CartItem, Product
from shop_api.schemas import CartIn, CartItemIn, CartOut

router = APIRouter(prefix="/carts", tags=["carts"])
DB = Annotated[Session, Depends(get_session)]


def _open_cart(db: Session, cart_id: uuid.UUID) -> Cart:
    cart = db.get(Cart, cart_id, with_for_update=True)
    if cart is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "cart not found")
    if cart.status != "open":
        raise HTTPException(status.HTTP_409_CONFLICT, "cart is not open")
    return cart


@router.post("", response_model=CartOut, status_code=status.HTTP_201_CREATED)
def create_cart(body: CartIn, db: DB) -> Cart:
    with db.begin():
        existing = db.scalar(select(Cart).where(Cart.session_id == body.session_id, Cart.status == "open"))
        if existing:
            return existing
        cart = Cart(session_id=body.session_id, customer_id=body.customer_id)
        db.add(cart)
        db.flush()
        db.refresh(cart)
    return cart


@router.get("/{cart_id}", response_model=CartOut)
def get_cart(cart_id: uuid.UUID, db: DB) -> Cart:
    cart = db.get(Cart, cart_id)
    if cart is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "cart not found")
    return cart


@router.post("/{cart_id}/items", response_model=CartOut)
def add_item(cart_id: uuid.UUID, body: CartItemIn, db: DB) -> Cart:
    with db.begin():
        cart = _open_cart(db, cart_id)
        if not db.scalar(select(Product.is_active).where(Product.product_id == body.product_id)):
            raise HTTPException(status.HTTP_404_NOT_FOUND, "product not found")
        stmt = insert(CartItem).values(cart_id=cart_id, product_id=body.product_id, quantity=body.quantity)
        db.execute(
            stmt.on_conflict_do_update(
                index_elements=[CartItem.cart_id, CartItem.product_id],
                set_={"quantity": CartItem.quantity + stmt.excluded.quantity},
            )
        )
        db.flush()
        db.refresh(cart)
    return cart


@router.delete("/{cart_id}/items/{product_id}", response_model=CartOut)
def remove_item(cart_id: uuid.UUID, product_id: uuid.UUID, db: DB) -> Cart:
    with db.begin():
        cart = _open_cart(db, cart_id)
        item = db.get(CartItem, (cart_id, product_id))
        if item is not None:
            db.delete(item)
        db.flush()
        db.refresh(cart)
    return cart
