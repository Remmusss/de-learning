FROM python:3.12-slim
ENV PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1 PYTHONUNBUFFERED=1
RUN useradd --create-home --uid 10001 app
WORKDIR /src
COPY week-1-source-ingestion/apps/simulator/pyproject.toml apps/simulator/
COPY week-1-source-ingestion/apps/simulator/src apps/simulator/src
RUN pip install ./apps/simulator
USER app
CMD ["simulator"]
