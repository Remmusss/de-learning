import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from prometheus_fastapi_instrumentator import Instrumentator

from shop_api.analytics_store import Cache, build_warehouse
from shop_api.routers import analytics, carts, catalog, customers, events, orders
from shop_api.settings import get_settings
from shop_api.sinks import build_sink

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    app.state.settings = settings
    app.state.sink = build_sink(settings)
    app.state.warehouse = build_warehouse(settings)
    app.state.cache = Cache(settings.redis_url)
    yield
    app.state.sink.close()


settings = get_settings()
app = FastAPI(
    title="shop-api",
    version="0.1.0",
    lifespan=lifespan,
    docs_url=f"{settings.api_prefix}/docs",
    openapi_url=f"{settings.api_prefix}/openapi.json",
)
app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origins,
    allow_methods=["*"],
    allow_headers=["*"],
)
for module in (catalog, customers, carts, orders, events, analytics):
    app.include_router(module.router, prefix=settings.api_prefix)

Instrumentator(excluded_handlers=[".*/health", "/metrics"]).instrument(app).expose(app, include_in_schema=False)


@app.get(f"{settings.api_prefix}/health")
def health() -> dict[str, str]:
    return {"status": "ok"}
