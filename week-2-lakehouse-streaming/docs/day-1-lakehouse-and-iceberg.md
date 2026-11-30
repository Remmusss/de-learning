# Ngày 1: Lakehouse, Parquet và Iceberg từ bên trong

**Kết quả cuối ngày:** bạn tạo, ghi và tiến hoá bảng Iceberg bằng Spark, đọc lại bằng Trino, và lần theo cây metadata từ `metadata.json` xuống tới từng file Parquet.

## 1. Mục tiêu

- Định dạng file: Parquet (cột), Avro (dòng), ORC. Row group, page, statistics, dictionary encoding.
- Table format: vấn đề của "thư mục chứa file Parquet" và cách Iceberg giải quyết (ACID, snapshot, schema/partition evolution, time travel).
- Cây metadata của Iceberg: metadata file → manifest list → manifest → data/delete file.
- Hidden partitioning và partition evolution.
- Catalog: JDBC (local), REST, Glue (AWS). Vì sao project chọn JDBC ở local.
- Spark Connect: kiến trúc client-server và giới hạn của nó.

## 2. Lý thuyết

### 2.1 Parquet trong 5 phút

- File chia thành **row group** (~128 MB). Mỗi row group lưu từng **column chunk**, và mỗi chunk chia thành **page**.
- Footer lưu **min/max/null count** cho từng column chunk. Nhờ đó engine bỏ qua cả row group không thoả `WHERE` (predicate pushdown).
- Encoding: dictionary (giá trị lặp như `event_type`), RLE, delta. Sau đó nén bằng zstd/snappy.
- Hệ quả thực tế: chọn ít cột thì đọc ít dữ liệu; dữ liệu được sắp xếp tốt thì min/max chặt và bỏ qua được nhiều hơn (ngày 4 sẽ đo).

### 2.2 Vì sao cần table format

Một thư mục Parquet "trần" gặp các vấn đề:
- Ghi dở dang thì người đọc thấy dữ liệu nửa vời.
- Không update/delete được theo dòng.
- Liệt kê hàng nghìn file trên S3 rất chậm.
- Đổi cột thì vỡ người đọc.
- Phải tự quản lý thư mục `date=...`.

**Iceberg** giải quyết bằng cách giữ một **cây metadata bất biến**. Mỗi commit tạo một **snapshot** mới, và catalog chỉ việc đổi con trỏ sang metadata file mới (atomic compare-and-swap).

```
catalog (JDBC: bảng iceberg_tables) ─▶ v3.metadata.json  (schema, partition spec, snapshots, refs)
                                         └─▶ snap-…avro  (manifest list: thống kê theo partition)
                                               └─▶ …-m0.avro (manifest: danh sách data file + min/max)
                                                     └─▶ data/…parquet, delete file
```

### 2.3 Hidden partitioning và evolution

- Khai báo `PARTITIONED BY (days(ingested_at))`. Người viết query chỉ cần `WHERE ingested_at >= …`; Iceberg tự suy ra partition nào cần đọc, không cần cột `date` phụ.
- Partition evolution: `ALTER TABLE … ADD PARTITION FIELD hours(ts)` chỉ áp dụng cho dữ liệu **mới**. Dữ liệu cũ giữ spec cũ và vẫn đọc đúng; không phải ghi lại.
- Transform: `identity`, `bucket(N, col)` (dùng cho bảng upsert theo khoá: `silver.orders` dùng `bucket(8, order_id)`), `truncate`, `years/months/days/hours`.

### 2.4 Format version 2 và delete file

- V2 cho phép **row-level delete**:
  - **Copy-on-write:** ghi lại file bị ảnh hưởng. Đọc nhanh, ghi chậm.
  - **Merge-on-read:** ghi position/equality delete file, gộp khi đọc. Ghi nhanh, đọc chậm dần nên cần compaction.
- Project bật merge-on-read cho `orders` và `inventory` vì hai bảng này update rất thường xuyên.

### 2.5 Catalog

| Catalog | Ở đâu | Ghi chú |
|---|---|---|
| JDBC (Postgres, database `iceberg`) | Local | Spark và Trino cùng dùng; hỗ trợ đầy đủ branch/tag |
| REST (Polaris, Lakekeeper, Nessie…) | Tuỳ chọn | Chuẩn mở, tách khỏi engine |
| Glue Data Catalog | AWS | Athena, EMR, Redshift, Firehose cùng đọc |

### 2.6 Spark Connect

- Client (máy bạn, Airflow) chỉ gửi **logical plan** qua gRPC tới server `sc://localhost:15002`. Server (container `spark`) thực thi.
- Client không cần Java. Đổi lại:
  - không dùng được RDD
  - Python UDF và `foreachBatch` đòi client và server cùng phiên bản Python
  
  Vì vậy toàn bộ job trong project viết bằng DataFrame/SQL thuần.

## 3. Đọc code

| File | Câu hỏi định hướng |
|---|---|
| [docker/spark/spark-defaults.conf](../docker/spark/spark-defaults.conf) | Catalog `lake` cấu hình bằng những key nào? `S3FileIO` trỏ endpoint nào? |
| [docker/trino/catalog/lake.properties](../docker/trino/catalog/lake.properties) | Trino và Spark dùng chung catalog bằng cách nào? |
| [common/spark.py](../pipelines/src/pipelines/common/spark.py) | Nhánh local và nhánh AWS khác nhau những gì? |
| [common/tables.py](../pipelines/src/pipelines/common/tables.py) | Bảng nào bucket theo khoá, bảng nào partition theo thời gian? Vì sao? |

## 4. Thực hành

```bash
make up WEEK=2
docker exec -it ecom-dp-trino-1 trino --catalog lake
```

Mở REPL Spark Connect trên host:

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.remote("sc://localhost:15002").getOrCreate()
spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.playground")
spark.sql("""CREATE TABLE lake.playground.events (id bigint, kind string, ts timestamp)
             USING iceberg PARTITIONED BY (days(ts))""")
spark.sql("INSERT INTO lake.playground.events VALUES (1,'a',current_timestamp()), (2,'b',current_timestamp())")
spark.sql("UPDATE lake.playground.events SET kind = 'z' WHERE id = 2")
spark.sql("SELECT * FROM lake.playground.events.snapshots").show(truncate=False)
spark.sql("SELECT file_path, record_count FROM lake.playground.events.files").show(truncate=False)
```

Trong Trino:

```sql
SELECT * FROM playground."events$snapshots";
SELECT * FROM playground."events$manifests";
SELECT * FROM playground.events FOR VERSION AS OF <snapshot_id_đầu_tiên>;
```

Mở RustFS console (http://localhost:9001), vào `lakehouse/warehouse/playground/events-*/metadata`. Mở file `*.metadata.json` mới nhất và tìm `current-snapshot-id`.

Xem metadata Parquet của một data file. Tải file về bằng console rồi chạy:

```python
import pyarrow.parquet as pq

f = pq.ParquetFile("downloaded.parquet")
print(f.metadata)
print(f.metadata.row_group(0).column(0).statistics)
```

## 5. Lab tự làm

**Lab 1.1: Partition evolution.**
1. Ghi 10.000 dòng vào `playground.events` với `ts` rải đều trong 3 ngày.
2. Chuyển partition sang `hours(ts)` bằng `ALTER TABLE … REPLACE PARTITION FIELD days(ts) WITH hours(ts)`, rồi ghi tiếp 10.000 dòng.
3. Dùng `SELECT spec_id, partition, record_count FROM lake.playground.events.files` để chứng minh tồn tại hai partition spec.
4. Trong Trino, chạy `EXPLAIN ANALYZE` cho query lọc 1 giờ cụ thể. So sánh số split/file được đọc ở vùng dữ liệu cũ và mới.

**Lab 1.2: Schema evolution.** Thêm cột `channel string`, đổi tên `kind` thành `event_kind`, và đổi `id` từ `int` sang `bigint` (nếu bạn tạo int).
- Đọc lại dữ liệu cũ: cột mới là `null`, cột đổi tên vẫn có dữ liệu.
- Giải thích vì sao Iceberg đổi tên cột an toàn được: nó theo dõi cột bằng **field id**, không bằng tên.

**Lab 1.3: Time travel và rollback.** Xoá nhầm `DELETE FROM … WHERE true`, sau đó phục hồi bằng:

```sql
CALL lake.system.rollback_to_snapshot('playground.events', <id>)
```

Ghi lại thời gian và số bước. Đây là kỹ năng bạn sẽ dùng trong diễn tập sự cố ở tuần 4.

Dọn dẹp: `DROP TABLE lake.playground.events PURGE`.

## 6. Tự kiểm tra

1. Predicate pushdown của Parquet hoạt động nhờ thông tin gì?
2. Iceberg đảm bảo ghi atomic bằng cách nào khi S3 không có "rename"?
3. Hidden partitioning khác partition kiểu Hive ở điểm nào?
4. Khi nào chọn merge-on-read, khi nào chọn copy-on-write?
5. Spark Connect lợi gì và mất gì so với `spark-submit`?

## 7. Hoàn thành khi

- [ ] Lần được cây metadata: snapshot → manifest list → manifest → file.
- [ ] Lab 1.1 có số liệu so sánh từ `EXPLAIN ANALYZE`; Lab 1.3 rollback thành công.

## Đọc thêm

- [Apache Iceberg spec](https://iceberg.apache.org/spec/)
- [Iceberg: Spark DDL and procedures](https://iceberg.apache.org/docs/latest/spark-ddl/)
- [Parquet format](https://parquet.apache.org/docs/file-format/)
- [Spark Connect overview](https://spark.apache.org/docs/3.5.3/spark-connect-overview.html)
