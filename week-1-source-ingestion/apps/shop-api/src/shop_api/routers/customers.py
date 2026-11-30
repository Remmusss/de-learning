import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from shop_api.db import get_session
from shop_api.models import Address, Customer
from shop_api.schemas import CustomerIn, CustomerOut, CustomerPatch
from shop_api.settings import COUNTRY_CURRENCY

router = APIRouter(prefix="/customers", tags=["customers"])
DB = Annotated[Session, Depends(get_session)]


def currency_for(country_code: str) -> str:
    try:
        return COUNTRY_CURRENCY[country_code.upper()]
    except KeyError as exc:
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_ENTITY, f"unsupported country {country_code}") from exc


@router.post("", response_model=CustomerOut, status_code=status.HTTP_201_CREATED)
def create_customer(body: CustomerIn, db: DB) -> Customer:
    with db.begin():
        exists = db.scalar(select(Customer.customer_id).where(func.lower(Customer.email) == body.email.lower()))
        if exists:
            raise HTTPException(status.HTTP_409_CONFLICT, "email already registered")
        country = body.country_code.upper()
        customer = Customer(
            email=body.email,
            full_name=body.full_name,
            phone=body.phone,
            country_code=country,
            currency=currency_for(country),
            marketing_opt_in=body.marketing_opt_in,
        )
        customer.addresses.append(Address(**body.address.model_dump(), is_default=True))
        db.add(customer)
        db.flush()
        db.refresh(customer)
    return customer


@router.get("/{customer_id}", response_model=CustomerOut)
def get_customer(customer_id: uuid.UUID, db: DB) -> Customer:
    customer = db.get(Customer, customer_id)
    if customer is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "customer not found")
    return customer


@router.patch("/{customer_id}", response_model=CustomerOut)
def update_customer(customer_id: uuid.UUID, body: CustomerPatch, db: DB) -> Customer:
    with db.begin():
        customer = db.get(Customer, customer_id, with_for_update=True)
        if customer is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "customer not found")
        changes = body.model_dump(exclude_unset=True)
        if "country_code" in changes:
            changes["country_code"] = changes["country_code"].upper()
            changes["currency"] = currency_for(changes["country_code"])
        for field, value in changes.items():
            setattr(customer, field, value)
        db.flush()
        db.refresh(customer)
    return customer
