import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import select
from sqlalchemy.orm import Session

from shop_api.db import get_session
from shop_api.models import Category, Inventory, Product
from shop_api.schemas import CategoryOut, ProductDetail, ProductOut

router = APIRouter(tags=["catalog"])
DB = Annotated[Session, Depends(get_session)]


@router.get("/categories", response_model=list[CategoryOut])
def list_categories(db: DB) -> list[Category]:
    return list(db.scalars(select(Category).order_by(Category.name)))


@router.get("/products", response_model=list[ProductOut])
def list_products(
    db: DB,
    category_id: int | None = None,
    q: str | None = Query(default=None, min_length=2),
    limit: int = Query(default=24, le=100),
    offset: int = Query(default=0, ge=0),
) -> list[Product]:
    stmt = select(Product).where(Product.is_active)
    if category_id is not None:
        stmt = stmt.where(Product.category_id == category_id)
    if q:
        stmt = stmt.where(Product.name.ilike(f"%{q}%"))
    return list(db.scalars(stmt.order_by(Product.name).limit(limit).offset(offset)))


@router.get("/products/{product_id}", response_model=ProductDetail)
def get_product(product_id: uuid.UUID, db: DB) -> ProductDetail:
    row = db.execute(
        select(Product, Inventory.quantity)
        .join(Inventory, Inventory.product_id == Product.product_id)
        .where(Product.product_id == product_id)
    ).first()
    if row is None:
        raise HTTPException(404, "product not found")
    product, stock = row
    return ProductDetail.model_validate({**ProductOut.model_validate(product).model_dump(), "stock": stock})
