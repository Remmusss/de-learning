# Ngày 4: Chất lượng dữ liệu end-to-end

**Kết quả cuối ngày:** bạn có bản đồ kiểm tra chất lượng cho toàn pipeline (ở đâu, kiểm gì, chặn hay cảnh báo), phát hiện được bất thường về volume, và khôi phục được bảng bị ghi sai bằng time travel trong vài phút.

## 1. Mục tiêu

- Các chiều chất lượng: completeness, uniqueness, validity, consistency, timeliness, accuracy.
- Shift-left: kiểm sớm nhất có thể (contract ở API, schema registry, quarantine, WAP, dbt test).
- Phân biệt kiểm tra tĩnh (rule) với kiểm tra thống kê (anomaly: volume, phân phối).
- Freshness SLA và đối soát (reconciliation) giữa nguồn và đích.
- Khôi phục sự cố: time travel, `rollback_to_snapshot`, chạy lại idempotent.
- Bàn về Great Expectations và Soda: project dùng framework SQL riêng vì chạy được qua Spark Connect.

## 2. Lý thuyết

### 2.1 Bản đồ kiểm tra của project

| Tầng | Cơ chế | Ví dụ | Khi vi phạm |
|---|---|---|---|
| API | Pydantic | `event_type` thuộc tập cho phép | HTTP 422 |
| Kafka | Schema Registry (BACKWARD) | thêm trường bắt buộc | Từ chối đăng ký schema |
| Producer | Avro serializer | sai kiểu | DLQ |
| Bronze | `from_avro` PERMISSIVE | payload hỏng | `bronze.clickstream_dlq` |
| Silver (dòng) | `CLICKSTREAM_REJECT_RULES` | event ở tương lai | `silver.clickstream_quarantine` |
| Silver (bảng) | WAP + `SILVER_SUITES` | trùng khoá, sai currency | Không publish, job lỗi |
| Marts | dbt test, contract, unit test | `relationships`, SCD không chồng lấn | `dbt build` lỗi hoặc cảnh báo |
| Nguồn | dbt `source freshness` | silver cũ hơn 24 giờ | error |

### 2.2 Anomaly theo volume

Rule tĩnh không bắt được trường hợp "hôm nay chỉ có 20 đơn thay vì 2.000". Tất cả rule đều pass, nhưng dữ liệu sai. Cần so với lịch sử:

```
z = (count_today - avg_7d) / stddev_7d   → |z| > 3 thì cảnh báo
```

Nhạy cảm với tính mùa vụ (cuối tuần), nên tốt hơn là so cùng thứ trong tuần.

### 2.3 Đối soát

Đếm cùng một thứ ở hai nơi, ví dụ số đơn theo trạng thái ở Postgres so với silver, rồi so sánh. Đây là kiểm tra mạnh nhất cho "pipeline có làm mất dữ liệu không". Đối soát định kỳ và lưu lịch sử chênh lệch.

### 2.4 Khôi phục bằng Iceberg

- `SELECT … FOR TIMESTAMP AS OF` hoặc `FOR VERSION AS OF`: xem dữ liệu ở quá khứ.
- `CALL lake.system.rollback_to_snapshot('silver.orders', <id>)`: đưa con trỏ `main` về snapshot cũ, không phải copy dữ liệu.
- Sau khi rollback, chạy lại job (idempotent nhờ MERGE theo `_seq`) để nạp lại dữ liệu đúng.
- Giới hạn: snapshot đã bị `expire_snapshots` thì không quay về được. Chính sách retention chính là RPO của bạn.

## 3. Đọc code

| File | Câu hỏi định hướng |
|---|---|
| [week-2 quality/suites.py](../../week-2-lakehouse-streaming/pipelines/src/pipelines/quality/suites.py) | Rule nào thuộc validity, rule nào thuộc consistency? |
| [models/staging/_staging.yml](../dbt/ecom/models/staging/_staging.yml) | Test nào có `severity: warn`? Vì sao? |
| [macros/helpers.sql → recency_within](../dbt/ecom/macros/helpers.sql) | Generic test này trả về gì khi vi phạm? |
| [models/marts/_marts.yml](../dbt/ecom/models/marts/_marts.yml) | `mutually_exclusive_ranges` bảo vệ điều gì cho SCD2? |

## 4. Thực hành

### 4.1 Đối soát

```bash
docker exec ecom-dp-postgres-1 psql -U shop -d shop -tAc "select count(*) from orders"
docker exec ecom-dp-trino-1 trino --catalog lake --execute "SELECT count(*) FROM silver.orders WHERE NOT _is_deleted"
docker exec ecom-dp-trino-1 trino --catalog lake --execute "SELECT count(*) FROM marts.fct_orders"
```

Ba con số có khớp không? `fct_orders` dùng inner join với `lines`, vậy đơn không có item thì sao?

### 4.2 Sự cố: ghi đè sai, rồi khôi phục

```sql
-- Trino
SELECT snapshot_id, committed_at, operation FROM silver."orders$snapshots" ORDER BY committed_at DESC LIMIT 3;
UPDATE silver.orders SET status = 'cancelled';
SELECT status, count(*) FROM silver.orders GROUP BY 1;
```

Khôi phục bằng Spark Connect:

```python
spark.sql("CALL lake.system.rollback_to_snapshot('silver.orders', <snapshot_id_trước_update>)")
```

Kiểm tra lại phân bố trạng thái, rồi ghi lại thời gian khôi phục (MTTR).

### 4.3 Freshness

```bash
cd week-3-modeling-orchestration/dbt/ecom
DBT_PROFILES_DIR=. ../../../.venv/Scripts/python -m dbt.cli.main source freshness
```

Dừng simulator 1 giờ rồi chạy lại. `silver.clickstream` chuyển sang WARN (ngưỡng 1 giờ).

## 5. Lab tự làm

**Lab 4.1: Anomaly theo volume (dbt singular test).**
- Viết `tests/orders_volume_anomaly.sql`: so số đơn của ngày gần nhất với trung bình và độ lệch chuẩn 7 ngày trước đó trong `agg_daily_sales`. Trả về dòng nếu `|z| > 3`.
- Đặt `severity: warn` và giải thích vì sao.
- Tạo dữ liệu giả để test kích hoạt (ví dụ một dbt seed có lịch sử 7 ngày), rồi xoá sau.

**Lab 4.2: Bảng lịch sử đối soát.** Viết model `mart_reconciliation` (materialized incremental, append) ghi mỗi lần chạy:
- `run_at`
- `oltp_orders`: đọc qua catalog `shop` của Trino, ví dụ `{{ source }}` khai báo cho `shop.public.orders`
- `silver_orders`, `fct_orders`
- chênh lệch

Thêm test: chênh lệch giữa silver và fct bằng 0.

**Lab 4.3: Chọn công cụ.** Viết một trang so sánh (trong ghi chú cá nhân) giữa framework hiện tại, Great Expectations và Soda Core theo các tiêu chí:
- chạy ở đâu
- engine hỗ trợ
- cách khai báo
- báo cáo
- chi phí vận hành

Kết luận dùng cái gì cho bronze/silver và cái gì cho marts.

## 6. Tự kiểm tra

1. Kể 6 chiều chất lượng dữ liệu kèm một ví dụ trong project cho mỗi chiều.
2. Vì sao "mọi test đều pass" vẫn có thể là dữ liệu sai?
3. Rollback Iceberg khác restore backup ở điểm nào?
4. `expire_snapshots` ảnh hưởng gì tới khả năng khôi phục?
5. Đặt freshness SLA dựa vào đâu?

## 7. Hoàn thành khi

- [ ] Đối soát 3 tầng và giải thích được mọi chênh lệch.
- [ ] Đã rollback thành công và ghi lại MTTR.
- [ ] Lab 4.1 kích hoạt đúng khi có dữ liệu bất thường.

## Đọc thêm

- [dbt: Source freshness](https://docs.getdbt.com/docs/deploy/source-freshness)
- [Iceberg: Time travel](https://iceberg.apache.org/docs/latest/spark-queries/#time-travel)
- [Great Expectations](https://docs.greatexpectations.io/), [Soda Core](https://docs.soda.io/soda-core/overview-main.html)
