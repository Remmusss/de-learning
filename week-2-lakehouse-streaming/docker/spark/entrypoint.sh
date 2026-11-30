#!/usr/bin/env bash
set -euo pipefail

args=(
  --conf "spark.sql.catalog.lake.jdbc.user=${ECOM_CATALOG_USER:-shop}"
  --conf "spark.sql.catalog.lake.jdbc.password=${ECOM_CATALOG_PASSWORD:-shop}"
  --conf "spark.sql.catalog.lake.s3.access-key-id=${AWS_ACCESS_KEY_ID}"
  --conf "spark.sql.catalog.lake.s3.secret-access-key=${AWS_SECRET_ACCESS_KEY}"
)

if [[ -n "${OPENLINEAGE_URL:-}" ]]; then
  args+=(
    --conf "spark.extraListeners=io.openlineage.spark.agent.OpenLineageSparkListener"
    --conf "spark.openlineage.transport.type=http"
    --conf "spark.openlineage.transport.url=${OPENLINEAGE_URL}"
    --conf "spark.openlineage.namespace=ecom-dp"
  )
fi

exec /opt/spark/sbin/start-connect-server.sh "${args[@]}"
