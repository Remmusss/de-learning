# Ngày 5: Orchestration với Airflow 3

**Kết quả cuối ngày:** pipeline chạy tự động hoàn toàn. Lakehouse chạy theo lịch, dbt chạy khi silver có dữ liệu mới, reverse ETL chạy khi marts sẵn sàng. Bạn backfill được tỷ giá cho một khoảng thời gian bất kỳ mà không tạo dữ liệu trùng.

## 1. Mục tiêu

- Kiến trúc Airflow 3: API server, scheduler, DAG processor, triggerer, executor; DAG bundle.
- Lập lịch theo thời gian (cron, data interval, logical date, `catchup`) và theo dữ liệu (**Asset**).
- Thiết kế task idempotent và atomic; retry với backoff; `max_active_runs`; pool giới hạn tài nguyên dùng chung.
- Backfill; deferrable operator (EMR Serverless trên AWS).
- dbt trong Airflow bằng Cosmos: mỗi model là một task, có test sau mỗi model.
- Một DAG chạy trên hai môi trường: `spark_job` chọn Spark Connect hoặc EMR Serverless theo `ECOM_ENV`.

## 2. Lý thuyết

### 2.1 Data interval và logical date

- `ingest_fx` có schedule `0 17 * * 1-5`. Run có `data_interval_start = thứ Hai 17:00`, `data_interval_end = thứ Ba 17:00`, và **chạy sau khi interval kết thúc**.
- Task dùng `{{ data_interval_start | ds }}` chứ không dùng `now()`. Nhờ vậy chạy lại run cũ vẫn cho đúng kết quả cũ. Đây là điều kiện để backfill.

### 2.2 Asset-aware scheduling

```
lakehouse_batch (*/30) ──outlet SILVER──▶ dbt_marts (schedule = SILVER | FX_RATES)
ingest_fx (cron)       ──outlet FX_RATES─┘        └── publish_marts (outlet MARTS) ──▶ reverse_etl (schedule = [MARTS])
```

- DAG phía sau không cần biết lịch của DAG phía trước, chỉ cần biết **dữ liệu nào** đã sẵn sàng. Thêm nguồn mới thì chỉ cần thêm asset.
- Asset event chỉ được phát khi task có outlet **thành công**. Vì vậy outlet `MARTS` đặt ở task cuối `publish_marts`, chứ không đặt trên mỗi task dbt (nếu đặt vậy, reverse ETL sẽ chạy hàng chục lần).

### 2.3 Idempotency là luật số 1

| Task | Vì sao chạy lại an toàn |
|---|---|
| `fx_rates` | MERGE theo `(rate_date, currency)` |
| `cdc_to_bronze` | Checkpoint của Structured Streaming |
| `silver_*` | MERGE với điều kiện `s._seq > t._seq` |
| dbt incremental | `unique_key` + `merge` |
| `segments_to_postgres` | Upsert + xoá dòng cũ, bỏ qua khi mart rỗng |

### 2.4 Tài nguyên và độ tin cậy

- `pool="spark"` (2 slot): chỉ 2 task Spark chạy song song trên một Spark Connect server.
- `max_active_runs=1`: hai run của `lakehouse_batch` không chồng nhau (MERGE cùng bảng sẽ gây conflict commit của Iceberg).
- `retries` + `retry_exponential_backoff` cho lỗi tạm thời (mạng, API tỷ giá).
- `dagrun_timeout`: run treo thì bị huỷ, tránh khoá lịch.

### 2.5 Cosmos

- Đọc dbt project bằng `dbt ls` (có cache) và sinh task group: mỗi model gồm `run` rồi `test`, mỗi snapshot và seed là một task.
- Ưu điểm: thấy model nào lỗi ngay trên UI, retry từng model, song song theo DAG của dbt.
- dbt nằm trong virtualenv riêng (`/opt/dbt-venv`) để không xung đột dependency với Airflow.
- Bài học có thật từ lúc dựng project: dbt tự import mọi module tên `dbt_*` tìm thấy trên `PYTHONPATH` để làm plugin. File DAG từng tên `dbt_marts.py` bị import nhầm và gây lỗi, nên đã đổi tên thành `build_marts.py`.

## 3. Đọc code

| File | Câu hỏi định hướng |
|---|---|
| [dags/dags_support/spark.py](../dags/dags_support/spark.py) | Cùng một lời gọi `spark_job(...)` sinh ra operator gì ở local và gì trên AWS? |
| [dags/lakehouse_batch.py](../dags/lakehouse_batch.py) | Dependency giữa các task được khai báo thế nào? Vì sao `stream_to_bronze` chỉ có ở local? |
| [dags/ingest_fx.py](../dags/ingest_fx.py) | `catchup=True` để làm gì? |
| [dags/build_marts.py](../dags/build_marts.py) | `install_deps`, `TestBehavior.AFTER_EACH` và `exclude` có tác dụng gì? |
| [week-4 dags/reverse_etl.py](../../week-4-governance-operations/dags/reverse_etl.py) | DAG của tuần 4 được nạp vào Airflow thế nào? |
| [docker/compose.yml](../docker/compose.yml) | Vì sao cần `PYTHONPATH=/opt/airflow/dags/week3`? |

## 4. Thực hành

```bash
make up WEEK=3
```

Mở http://localhost:8089 (không cần đăng nhập).
- Bật các DAG và xem tab **Assets** để quan sát quan hệ giữa các asset.
- Trigger `lakehouse_batch`, rồi quan sát `dbt_marts` tự chạy khi `silver_clickstream` thành công.

```bash
docker exec ecom-dp-airflow-1 airflow dags list
docker exec ecom-dp-airflow-1 airflow dags list-import-errors
docker exec ecom-dp-airflow-1 airflow pools list
```

Backfill tỷ giá tháng 10. Chạy hai lần liên tiếp để chứng minh idempotency:

```bash
docker exec ecom-dp-airflow-1 airflow backfill create --dag-id ingest_fx \
  --from-date 2026-10-01 --to-date 2026-10-31 --reprocess-behavior completed
docker exec ecom-dp-trino-1 trino --catalog lake --execute \
  "SELECT count(*), count(DISTINCT (rate_date, currency)) FROM bronze.fx_rates"
```

Hai con số phải bằng nhau.

Quan sát retry: tạm sửa `API` trong `fx_rates.py` sang một domain không tồn tại, rồi trigger `ingest_fx`. Task retry 3 lần với khoảng chờ tăng dần. Hoàn tác sau khi xem.

## 5. Lab tự làm

**Lab 5.1: DAG `data_quality_report`.**
- Lịch: `schedule=[MARTS]`.
- Task 1: chạy `dbt source freshness` qua `BashOperator` hoặc Cosmos `DbtSourceOperator`.
- Task 2: chạy các query đối soát ở Ngày 4 bằng `trino` client, rồi ghi kết quả vào `serving.dq_report` (bạn tự tạo bảng qua Alembic).
- Task 3: nếu có chênh lệch thì gọi callback `on_failure_callback` để log cảnh báo (tuần 4 sẽ chuyển sang alert thật).

**Lab 5.2: Dynamic task mapping.** Viết lại `lakehouse_batch` dùng `.expand()` trên danh sách bảng thay cho vòng `for`. Thêm tham số DAG (`params`) để chỉ chạy một số bảng. So sánh hai cách: UI, retry, khả năng đọc code.

**Lab 5.3: SLA và timeout.** Đặt `execution_timeout` cho mỗi task Spark là 15 phút. Thêm một DAG-level callback ghi log khi run vượt 30 phút. Giải thích khác biệt giữa `execution_timeout` và `dagrun_timeout`.

## 6. Tự kiểm tra

1. Logical date và thời điểm chạy thực tế khác nhau thế nào?
2. Vì sao task không nên dùng `datetime.now()`?
3. Asset scheduling giải quyết vấn đề gì của `ExternalTaskSensor`?
4. Pool khác `max_active_tasks` ở điểm nào?
5. Deferrable operator tiết kiệm tài nguyên bằng cách nào?

## 7. Hoàn thành khi

- [ ] Chuỗi `lakehouse_batch` → `dbt_marts` → `reverse_etl` tự chạy thành công.
- [ ] Backfill FX hai lần mà không trùng dữ liệu.
- [ ] Lab 5.1 chạy được và có dữ liệu trong `serving.dq_report`.

## Đọc thêm

- [Airflow: Asset-aware scheduling](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/asset-scheduling.html)
- [Airflow: Best practices](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html)
- [Astronomer Cosmos](https://astronomer.github.io/astronomer-cosmos/)
