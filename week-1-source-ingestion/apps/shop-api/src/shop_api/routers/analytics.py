import uuid
from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from sqlalchemy import select
from sqlalchemy.orm import Session

from shop_api.analytics_store import realtime_kpis
from shop_api.db import get_session
from shop_api.models import CustomerSegment, Product
from shop_api.schemas import DailySales, KpiPoint, ProductOut, Recommendation

router = APIRouter(tags=["analytics"])
DB = Annotated[Session, Depends(get_session)]

DAILY_SALES_SQL = """
SELECT CAST(date_day AS varchar) AS date_day, orders, revenue_usd, avg_order_value_usd
FROM agg_daily_sales
ORDER BY date_day DESC
LIMIT {days}
"""


@router.get("/analytics/realtime", response_model=list[KpiPoint])
def realtime(request: Request, db: DB, minutes: int = Query(default=60, le=1440)) -> list[dict[str, Any]]:
    return realtime_kpis(request.app.state.settings, db, minutes)


@router.get("/analytics/daily-sales", response_model=list[DailySales])
def daily_sales(request: Request, days: int = Query(default=30, le=365)) -> list[dict[str, Any]]:
    state = request.app.state
    rows = state.cache.get_or_set(
        f"daily-sales:{days}", 300, lambda: state.warehouse.query(DAILY_SALES_SQL.format(days=days))
    )
    return sorted(rows, key=lambda r: r["date_day"])


@router.get("/recommendations/{customer_id}", response_model=Recommendation)
def recommendations(customer_id: uuid.UUID, db: DB) -> Recommendation:
    segment = db.get(CustomerSegment, customer_id)
    if segment is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "no segment yet")
    ids = [uuid.UUID(p) for p in segment.recommended_product_ids]
    products = db.scalars(select(Product).where(Product.product_id.in_(ids), Product.is_active)).all()
    return Recommendation(
        customer_id=customer_id,
        segment=segment.segment,
        products=[ProductOut.model_validate(p) for p in products],
    )
