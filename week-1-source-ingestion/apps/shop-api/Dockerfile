FROM python:3.12-slim AS build
ENV PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /src
COPY week-1-source-ingestion/apps/shop-api/pyproject.toml apps/shop-api/
COPY week-1-source-ingestion/apps/shop-api/src apps/shop-api/src
RUN python -m venv /opt/venv && /opt/venv/bin/pip install ./apps/shop-api

FROM python:3.12-slim
RUN useradd --create-home --uid 10001 app
COPY --from=build /opt/venv /opt/venv
WORKDIR /app
COPY week-1-source-ingestion/contracts contracts
COPY week-1-source-ingestion/apps/shop-api/alembic alembic
COPY week-1-source-ingestion/apps/shop-api/alembic.ini alembic.ini
ENV PATH=/opt/venv/bin:$PATH PYTHONUNBUFFERED=1 ECOM_CONTRACTS_DIR=/app/contracts
USER app
EXPOSE 8000
CMD ["sh", "-c", "alembic upgrade head && uvicorn shop_api.main:app --host 0.0.0.0 --port 8000 --proxy-headers --forwarded-allow-ips '*'"]
