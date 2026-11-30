# Ngày 3: Silver, CDC MERGE, dữ liệu trễ và write-audit-publish

**Kết quả cuối ngày:** silver phản ánh đúng trạng thái hiện tại của OLTP. Dữ liệu xấu bị chặn trước khi tới người dùng, và bạn chứng minh được điều đó bằng cách cố tình làm hỏng dữ liệu.

## 1. Mục tiêu

- Áp dụng CDC log thành bảng trạng thái: lấy phiên bản mới nhất theo khoá và thứ tự `seq`, soft delete, idempotency.
- `MERGE INTO` với Iceberg; vì sao project liệt kê cột tường minh.
- Incremental processing bằng watermark `max(_ingested_at) - safety window`.
- Clickstream: khử trùng theo `event_id`, gắn cờ event trễ, đưa bản ghi vi phạm sang bảng quarantine.
- **Write-Audit-Publish (WAP):** ghi vào branch `audit`, kiểm tra, rồi `fast_forward` sang `main`.
- Framework kiểm tra chất lượng tự viết: các kiểm tra gộp vào **một lần quét**.

## 2. Lý thuyết

### 2.1 Từ log thay đổi sang trạng thái

Với mỗi khoá chính, giữ bản ghi có `_seq` (LSN) lớn nhất trong batch, rồi MERGE vào silver:

```sql
WHEN MATCHED AND s._seq > t._seq THEN UPDATE …
WHEN NOT MATCHED THEN INSERT …
```

Điều kiện `s._seq > t._seq` đem lại ba tính chất:
- **Idempotent:** chạy lại batch cũ không thay đổi gì.
- **Chịu được dữ liệu đến sai thứ tự:** thay đổi cũ hơn không ghi đè thay đổi mới.
- **Chịu được trùng lặp** từ việc mất checkpoint ở ngày 2.

Delete được giữ dưới dạng `_is_deleted = true` (soft delete) để tầng mart có thể phân tích lịch sử. Lưu ý: Iceberg dành riêng tên `_deleted` cho metadata column, nên không dùng tên đó.

### 2.2 Incremental an toàn

- Chỉ đọc bronze có `ingested_at >= max(silver._ingested_at) - 1 giờ`.
- Cửa sổ an toàn 1 giờ chấp nhận đọc lại một phần (rẻ, và MERGE vốn idempotent) để không bỏ sót dữ liệu ghi trễ do clock skew hoặc commit chậm.

### 2.3 Chất lượng dữ liệu: chặn hay chỉ cảnh báo?

| Loại kiểm tra | Hành động | Ví dụ |
|---|---|---|
| Theo dòng | Đưa sang quarantine, pipeline chạy tiếp | event không rõ `event_type`, event có thời gian trong tương lai |
| Theo bảng | Chặn publish (WAP) | trùng khoá, tổng đơn hàng không khớp, sai mã tiền tệ |
| Theo xu hướng | Cảnh báo (tuần 3) | số đơn hôm nay giảm 80% so với trung bình |

### 2.4 Write-Audit-Publish bằng branch của Iceberg

```
main ── s1 ── s2 ───────────────── s3 (fast-forward)
               └── audit ── s3 ──┘   (kiểm tra trên branch audit)
```

1. `ALTER TABLE t CREATE OR REPLACE BRANCH audit`.
2. `SET spark.wap.branch = audit`: mọi ghi, kể cả MERGE, đi vào branch.
3. Chạy kiểm tra trên `t.branch_audit`.
4. Nếu đạt: `CALL lake.system.fast_forward('ns.t', 'main', 'audit')`. Người đọc `main` thấy dữ liệu mới **một cách nguyên tử**.
5. Nếu không đạt: `main` không đổi. Dữ liệu xấu nằm trên `audit` để điều tra.

So với "ghi rồi kiểm tra rồi xoá nếu sai", WAP không bao giờ để người đọc thấy dữ liệu xấu, kể cả chỉ trong vài giây.

## 3. Đọc code

| File | Câu hỏi định hướng |
|---|---|
| [transforms/silver_cdc.py](../pipelines/src/pipelines/transforms/silver_cdc.py) | `latest_changes` sắp xếp theo gì khi hai bản ghi cùng `_seq`? Vì sao parse mọi cột thành string trước khi `cast`? |
| [common/iceberg.py](../pipelines/src/pipelines/common/iceberg.py) | Lần chạy đầu (bảng chưa có snapshot) xử lý thế nào? Vì sao `unset` nằm trong `finally`? |
| [quality/checks.py](../pipelines/src/pipelines/quality/checks.py) | `build_query` gộp nhiều kiểm tra vào một câu SQL thế nào? |
| [quality/suites.py](../pipelines/src/pipelines/quality/suites.py) | Rule nào chặn publish, rule nào chỉ đưa sang quarantine? |
| [transforms/silver_clickstream.py](../pipelines/src/pipelines/transforms/silver_clickstream.py) | Vì sao điều kiện `ON` có `t.event_ts >= TIMESTAMP '…'`? |

## 4. Thực hành

```bash
make silver
docker exec -it ecom-dp-trino-1 trino --catalog lake
```

```sql
SELECT status, count(*) FROM silver.orders GROUP BY 1;
SELECT name, type, snapshot_id FROM silver."orders$refs";
SELECT count(*), count(DISTINCT event_id) FROM bronze.clickstream;
SELECT count(*) FROM silver.clickstream;
SELECT reject_reason, count(*) FROM silver.clickstream_quarantine GROUP BY 1;
SELECT count_if(is_late) FROM silver.clickstream;
```

Đối soát OLTP và silver (đây là kỹ năng cốt lõi của DE):

```bash
docker exec ecom-dp-postgres-1 psql -U shop -d shop -tAc "select status, count(*) from orders group by 1 order by 1"
docker exec ecom-dp-trino-1 trino --catalog lake --execute "SELECT status, count(*) FROM silver.orders WHERE NOT _is_deleted GROUP BY 1 ORDER BY 1"
```

Hai kết quả phải khớp sau khi chạy `make bronze silver` với dữ liệu mới.

### Cố tình làm hỏng dữ liệu để thấy WAP chặn

Chèn một CDC event giả có `currency = 'XXX'` vào bronze:

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.remote("sc://localhost:15002").getOrCreate()
row = spark.sql("SELECT * FROM lake.bronze.cdc_events WHERE source_table='orders' LIMIT 1").collect()[0]
bad = row.row_json.replace('"currency":"', '"currency":"XXX","_x":"')
spark.createDataFrame(
    [(row.source_table, "u", row.seq + 10**12, row.source_ts, row.key_json, bad)],
    "source_table string, op string, seq bigint, source_ts timestamp, key_json string, row_json string",
).selectExpr("*", "current_timestamp() AS ingested_at").writeTo("lake.bronze.cdc_events").append()
```

```bash
make silver_cdc
```

Mong đợi: job lỗi với `DataQualityError: lake.silver.orders: {'accepted_values(currency)': 1}`. Trong Trino, `silver.orders` (main) không đổi, còn `FOR VERSION AS OF 'audit'` chứa bản ghi xấu.

Dọn dẹp: xoá bản ghi giả trong bronze, rồi chạy lại.

```sql
DELETE FROM lake.bronze.cdc_events WHERE row_json LIKE '%"_x":%'
```

## 5. Lab tự làm

**Lab 3.1: Kiểm tra freshness và volume.**
- Thêm vào `quality/checks.py` hai kiểm tra:
  - `freshness(column, max_age_minutes)`: lỗi nếu `max(column)` cũ hơn ngưỡng.
  - `row_count_between(min, max)`.
- Gắn chúng vào suite `clickstream`.
- Viết unit test cho SQL sinh ra, theo mẫu `test_pure.py`.

**Lab 3.2: Silver cho bảng review.**
- Thêm `product_reviews` (tuần 1, Lab 2.1) vào `SOURCE_TABLES`, kèm suite kiểm tra `rating` trong khoảng 1–5.
- Chạy `make bronze silver` và đối soát số dòng với Postgres.

**Lab 3.3: SCD trong silver?**
- Silver hiện chỉ giữ trạng thái mới nhất. Thiết kế (chưa cần code) một bảng `silver.customers_history` giữ mọi phiên bản: cột nào, partition gì, MERGE thế nào?
- So sánh với cách tuần 3 dựng SCD2 trong dbt từ bronze. Đâu là nơi đúng để làm SCD, và vì sao?

## 6. Tự kiểm tra

1. Vì sao `WHEN MATCHED AND s._seq > t._seq` làm MERGE trở nên idempotent?
2. Bản ghi delete của Debezium có `after = null`. Silver lấy khoá từ đâu?
3. WAP khác staging table và swap ở điểm nào?
4. Khi nào nên quarantine theo dòng, khi nào nên chặn cả batch?
5. Cửa sổ an toàn 1 giờ đánh đổi điều gì?

## 7. Hoàn thành khi

- [ ] Đối soát Postgres và silver khớp.
- [ ] Đã thấy WAP chặn dữ liệu xấu và `main` không bị ảnh hưởng.
- [ ] Lab 3.1 có test pass; Lab 3.2 có bảng `silver.product_reviews`.

## Đọc thêm

- [Iceberg: Branching and tagging](https://iceberg.apache.org/docs/latest/branching/)
- [Iceberg: Write-Audit-Publish](https://iceberg.apache.org/docs/latest/spark-writes/#write-audit-publish)
- [Iceberg: MERGE INTO](https://iceberg.apache.org/docs/latest/spark-writes/#merge-into)
