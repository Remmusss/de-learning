# Ngày 4: Hiệu năng Spark và bảo trì bảng Iceberg

**Kết quả cuối ngày:** bạn đọc được physical plan và Spark UI, tái hiện và xử lý được data skew, giải quyết được vấn đề small files bằng compaction, và có số liệu trước/sau để chứng minh.

## 1. Mục tiêu

- Mô hình thực thi: job → stage → task; shuffle là ranh giới giữa các stage.
- Đọc `explain("formatted")`: scan, filter pushdown, exchange, join strategy.
- Chiến lược join: broadcast hash, sort-merge, shuffle hash. AQE: coalesce partition, skew join, chuyển sang broadcast khi chạy.
- Data skew và kỹ thuật salting.
- Small files: nguyên nhân (streaming, MERGE nhỏ), hậu quả, cách chữa (`rewrite_data_files`, sort order).
- Vòng đời metadata: `expire_snapshots`, `rewrite_manifests`, `remove_orphan_files`.

## 2. Lý thuyết

### 2.1 Từ code tới task

- Mỗi action (`count`, `write`) sinh một **job**. Job chia thành **stage** tại các phép cần shuffle (`groupBy`, `join`, `repartition`). Mỗi stage có số **task** bằng số partition.
- **Shuffle** ghi dữ liệu trung gian ra đĩa rồi chuyển qua mạng. Đây là nguồn chậm chính, nên mục tiêu tối ưu là **ít shuffle hơn và shuffle ít dữ liệu hơn**.
- `spark.sql.shuffle.partitions` mặc định là 200; project đặt 8 cho máy local. AQE gộp các partition nhỏ lúc chạy.

### 2.2 Join

| Chiến lược | Khi nào | Chi phí |
|---|---|---|
| Broadcast hash | Một bên nhỏ (< `autoBroadcastJoinThreshold`, mặc định 10 MB) | Không shuffle bên lớn |
| Sort-merge | Hai bên lớn | Shuffle và sort cả hai bên |
| Shuffle hash | Một bên vừa phải | Shuffle cả hai, không sort |

AQE có thể đổi sort-merge thành broadcast khi thấy kích thước thật sau stage trước.

### 2.3 Skew

- Một khoá chiếm phần lớn dữ liệu (sản phẩm "hot" theo phân phối Zipf của simulator) khiến một task chạy rất lâu trong khi các task khác ngồi chờ.
- Cách nhận biết: Spark UI → Stage → **Summary Metrics**, khi max duration lớn hơn median nhiều lần.
- Cách chữa:
  - `spark.sql.adaptive.skewJoin.enabled` (đã bật) tự tách partition lệch.
  - **Salting:** thêm hậu tố ngẫu nhiên `0..N-1` vào khoá ở bên lớn, nhân bản bên nhỏ N lần, join theo cả khoá và salt.

### 2.4 Small files

- Mỗi micro-batch hoặc MERGE nhỏ tạo vài file nhỏ. Sau vài ngày, bảng có hàng nghìn file vài KB. Hậu quả:
  - planning chậm (nhiều manifest entry)
  - mở file tốn chi phí
  - S3 GET tốn tiền
  - statistics lỏng nên skip kém
- `rewrite_data_files` với `strategy => 'binpack'` gộp file về kích thước mục tiêu (`write.target-file-size-bytes`, mặc định 512 MB). Với `strategy => 'sort'` (silver clickstream sắp theo `session_id, event_ts`), min/max trở nên chặt và query theo session bỏ qua được nhiều file.
- `rewrite_position_delete_files`: gộp delete file của merge-on-read.
- `expire_snapshots`: xoá snapshot cũ và file không còn được tham chiếu, đổi lại mất khả năng time travel quá xa.
- `remove_orphan_files`: dọn file rác từ các lần ghi thất bại. Cẩn thận với job đang ghi; luôn đặt `older_than`.

## 3. Đọc code

| File | Câu hỏi định hướng |
|---|---|
| [maintenance/compact.py](../pipelines/src/pipelines/maintenance/compact.py) | Thứ tự các procedure có quan trọng không? Vì sao `retain_last => 10`? |
| [docker/spark/spark-defaults.conf](../docker/spark/spark-defaults.conf) | Những cấu hình AQE nào đang bật? |
| [common/tables.py](../pipelines/src/pipelines/common/tables.py) | `WRITE ORDERED BY` của silver clickstream ảnh hưởng gì khi ghi? |

## 4. Thực hành

### 4.1 Đọc plan

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.remote("sc://localhost:15002").getOrCreate()
q = spark.sql("""
  SELECT p.category_id, sum(i.quantity * i.unit_price) AS revenue
  FROM lake.silver.order_items i JOIN lake.silver.products p ON i.product_id = p.product_id
  WHERE i.created_at >= current_date() - INTERVAL 7 DAYS
  GROUP BY 1""")
q.explain("formatted")
q.show()
```

Trong plan, tìm `BroadcastHashJoin` hay `SortMergeJoin`, xem `PushedFilters`, và đếm số `Exchange`. Mở http://localhost:4040 → **SQL / DataFrame** và xem sơ đồ cùng thời gian của từng node.

### 4.2 Small files: đo trước và sau

```sql
-- Trino
SELECT count(*) AS files, round(avg(file_size_in_bytes)/1024) AS avg_kb FROM silver."clickstream$files";
SELECT count(*) FROM silver."clickstream$snapshots";
```

```bash
make compact
```

Chạy lại hai query trên. Mong đợi: số file giảm mạnh, avg_kb tăng; số snapshot không vượt quá `retain_last` cộng các snapshot mới hơn 3 ngày.

### 4.3 Hiệu quả của sort order

```sql
EXPLAIN ANALYZE SELECT count(*) FROM silver.clickstream WHERE session_id = '<một session_id có thật>';
```

So sánh `Input: … rows` và số split trước và sau compaction sort.

## 5. Lab tự làm

**Lab 4.1: Tái hiện và chữa skew.** Viết `labs/skew_experiment.py`:
1. Sinh một bảng fact giả 5 triệu dòng, trong đó 60% dòng có `product_id = 'HOT'`, bằng `spark.range` cộng biểu thức.
2. Join với bảng 1.000 sản phẩm sau khi **tắt** broadcast (`spark.sql.autoBroadcastJoinThreshold = -1`) và tắt `skewJoin`.
3. Ghi lại thời gian và độ lệch giữa các task trong Spark UI.
4. Áp dụng salting với N = 16, đo lại.
5. Bật lại AQE skew join (bỏ salting), đo lại.
6. Lập bảng 3 kết quả và rút ra khi nào nên tự salting.

**Lab 4.2: Lịch bảo trì.** Thêm tham số `--tables` cho `compact.py` để bảo trì riêng từng bảng. Thêm bước `remove_orphan_files(older_than => now - 3 days)`. Đề xuất tần suất cho từng bảng (bronze, silver CDC, silver clickstream) dựa trên tốc độ sinh file đo được ở 4.2.

**Lab 4.3: Tối ưu kích thước file khi ghi.** Đặt `write.target-file-size-bytes` = 64 MB và `write.distribution-mode = hash` cho `silver.clickstream`. Chạy một ngày dữ liệu, đo số file, và giải thích vì sao `distribution-mode` giảm số file nhỏ.

## 6. Tự kiểm tra

1. Một `groupBy` rồi `join` tạo ra mấy stage? Vì sao?
2. Khi nào broadcast join gây OOM?
3. AQE skew join khác salting thủ công ở điểm nào?
4. `expire_snapshots` ảnh hưởng gì tới time travel và tới rollback?
5. Vì sao streaming vào Iceberg chắc chắn sẽ cần compaction?

## 7. Hoàn thành khi

- [ ] Đọc được plan: chỉ ra join strategy, filter pushdown và số exchange.
- [ ] Có số liệu small files trước/sau compaction.
- [ ] Lab 4.1 có bảng 3 kết quả kèm kết luận.

## Đọc thêm

- [Spark SQL performance tuning](https://spark.apache.org/docs/3.5.3/sql-performance-tuning.html)
- [Iceberg: Maintenance](https://iceberg.apache.org/docs/latest/maintenance/)
- [Iceberg: Spark procedures](https://iceberg.apache.org/docs/latest/spark-procedures/)
