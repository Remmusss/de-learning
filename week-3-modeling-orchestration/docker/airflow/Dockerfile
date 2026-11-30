FROM apache/airflow:3.0.6-python3.12

USER root
RUN python -m venv /opt/dbt-venv && chown -R airflow:0 /opt/dbt-venv
USER airflow

RUN /opt/dbt-venv/bin/pip install --no-cache-dir \
      "dbt-core~=1.11.0" "dbt-trino~=1.11.0" "dbt-athena~=1.11.0"

COPY --chown=airflow:0 week-2-lakehouse-streaming/pipelines /opt/pipelines
RUN pip uninstall -y apache-airflow-providers-snowflake \
 && pip install --no-cache-dir \
      "apache-airflow==3.0.6" \
      "apache-airflow-providers-amazon" \
      "apache-airflow-providers-openlineage" \
      "astronomer-cosmos>=1.10" \
      "/opt/pipelines[spark,serving]"

ENV ECOM_DBT_EXECUTABLE=/opt/dbt-venv/bin/dbt
