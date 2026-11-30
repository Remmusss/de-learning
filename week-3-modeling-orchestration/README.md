# Tuần 3: Mô hình hoá, warehouse, chất lượng dữ liệu và orchestration

> Silver mới là dữ liệu sạch. Người dùng nghiệp vụ cần **mô hình**: đơn hàng theo ngày, khách hàng theo phân khúc, phễu chuyển đổi. Tuần này bạn mô hình hoá theo Kimball bằng dbt, chọn engine truy vấn phù hợp (Trino, Athena, Redshift), dựng hàng rào chất lượng, và để Airflow vận hành toàn bộ một cách tự động theo dữ liệu.

## Kết quả cuối tuần

- Star schema có `dim_customer` (SCD2 dựng từ CDC log), `dim_product` (dbt snapshot), `dim_date`, `fct_order_items`, `fct_orders`, `fct_sessions`, `fct_order_lifecycle`, cùng các mart cho marketing và finance.
- `dbt build` xanh với test, contract, unit test và source freshness.
- Airflow 3 tự chạy: `lakehouse_batch` theo lịch → asset `SILVER` → `dbt_marts` → asset `MARTS`.
- Stack tuần 3: Athena workgroup, Redshift Serverless (bật/tắt), MWAA (bật/tắt).

## Lịch học

| Ngày | Chủ đề | File |
|---|---|---|
| 1 | Dimensional modeling (Kimball), grain, SCD, bus matrix | [day-1-dimensional-modeling.md](docs/day-1-dimensional-modeling.md) |
| 2 | dbt nâng cao: incremental, snapshot, macro, test, contract, unit test | [day-2-dbt-advanced.md](docs/day-2-dbt-advanced.md) |
| 3 | Query engine và warehouse: Trino, Athena, Redshift | [day-3-warehouse-engines.md](docs/day-3-warehouse-engines.md) |
| 4 | Chất lượng dữ liệu end-to-end, time travel, rollback | [day-4-data-quality.md](docs/day-4-data-quality.md) |
| 5 | Airflow 3: asset, backfill, pool, Cosmos | [day-5-airflow.md](docs/day-5-airflow.md) |
| 6 | Query và orchestration trên AWS: Athena, Redshift, MWAA | [day-6-query-and-orchestration-on-aws.md](docs/day-6-query-and-orchestration-on-aws.md) |

## Code của tuần

| Thư mục | Vai trò |
|---|---|
| [dbt/ecom](dbt/ecom) | dbt project: `staging` → `intermediate` → `marts` (core, finance, marketing), `redshift`, `snapshots`, `macros`, `seeds` |
| [dags](dags) | DAG Airflow 3: `ingest_fx`, `lakehouse_batch`, `dbt_marts`, `maintenance`; `dags_support` chọn Spark local hay EMR |
| [docker](docker) | Image Airflow (dbt nằm trong virtualenv riêng) |
| [infra](infra) | Stack tuần 3: query (Athena), warehouse (Redshift), orchestration (MWAA) |

## Chạy stack của tuần

```bash
make up WEEK=3
make dbt-build
```

Airflow: http://localhost:8089.
