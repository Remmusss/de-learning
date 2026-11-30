# Ngày 2: Spark Structured Streaming, từ Kafka vào bronze

**Kết quả cuối ngày:** bronze chứa toàn bộ CDC và clickstream. Bạn chứng minh được chạy lại job không tạo bản ghi trùng (nhờ checkpoint), và biết làm gì khi checkpoint mất.

## 1. Mục tiêu

- Mô hình Structured Streaming: unbounded table, micro-batch, trigger (`availableNow`, `processingTime`, `continuous`).
- Checkpoint (offset log + commit log) và exactly-once khi sink là Iceberg.
- Đọc Kafka: `subscribe` / `subscribePattern`, `startingOffsets`, `maxOffsetsPerTrigger`, `failOnDataLoss`.
- Giải mã Avro wire format của Confluent bằng `from_avro`; tách bản ghi hỏng sang DLQ.
- Thiết kế bronze "generic" cho CDC: một bảng `cdc_events` cho mọi bảng nguồn.

## 2. Lý thuyết

### 2.1 Structured Streaming

- Spark coi stream là một bảng vô hạn, và query là phép biến đổi trên bảng đó. Mỗi trigger xử lý phần dữ liệu mới.
- `trigger(availableNow=True)`: xử lý hết dữ liệu đang có (có thể chia nhiều batch) rồi dừng. Đây là cách chạy streaming theo lịch batch: rẻ, dễ orchestrate bằng Airflow, mà vẫn giữ đảm bảo của streaming.
- `processingTime="1 minute"`: chạy liên tục. Dùng khi cần độ trễ thấp và chấp nhận cluster luôn bật.

### 2.2 Checkpoint và exactly-once

- Trước mỗi batch, Spark ghi **offset dự định đọc** vào `checkpointLocation/offsets`. Sau khi sink commit, Spark ghi `commits/`.
- Sink Iceberg idempotent theo batch id: nếu job chết giữa chừng, lần chạy sau xử lý lại đúng batch đó và Iceberg không ghi đúp. Kết quả là exactly-once **từ Kafka tới bronze**.
- Mất checkpoint đồng nghĩa với mất trí nhớ. Job đọc lại từ `startingOffsets=earliest` và **sinh dữ liệu trùng** trong bronze. Silver phải chịu được điều này: khử trùng theo `event_id` và theo `_seq` của CDC.
- `failOnDataLoss=false` cho CDC: nếu retention của Kafka đã xoá offset cũ thì bỏ qua thay vì dừng. Đó là quyết định có ý thức, và cần alert đi kèm.

### 2.3 Bronze generic cho CDC

| Cột | Nguồn Debezium | Nguồn DMS (AWS) |
|---|---|---|
| `source_table` | `source.table` | tên thư mục |
| `op` | `op` (c/u/d/r) | `Op` (I/U/D) được map sang c/u/d |
| `seq` | `source.lsn` | `unix_micros(_dms_ts)` |
| `row_json` | `after`, hoặc `before` khi delete | `to_json(struct(*cols))` |
| `ingested_at` | `current_timestamp()` | `current_timestamp()` |

Lợi ích: thêm bảng nguồn không cần đổi bronze, và bronze giữ nguyên vẹn mọi thay đổi để replay. Silver mới là nơi áp schema có kiểu.

### 2.4 Avro qua Kafka

- Bỏ 5 byte đầu (magic và schema id): `substring(value, 6, length(value) - 5)`, rồi gọi `from_avro(payload, schema_json, {"mode": "PERMISSIVE"})`.
- Ở chế độ PERMISSIVE, bản ghi hỏng trả về `null` thay vì làm job chết. Job tách bản ghi đó sang `bronze.clickstream_dlq` cùng partition và offset để điều tra.
- Hạn chế: `from_avro` dùng một schema cố định. Khi schema tiến hoá, phải dùng schema mới nhất có tương thích ngược (BACKWARD). Lý do chọn BACKWARD ở tuần 1 chính là ở đây.

## 3. Đọc code

| File | Câu hỏi định hướng |
|---|---|
| [ingestion/cdc_to_bronze.py](../pipelines/src/pipelines/ingestion/cdc_to_bronze.py) | Vì sao lọc `op IN ('c','u','d','r')`? Nhánh AWS lấy schema của file Parquet như thế nào? |
| [ingestion/stream_to_bronze.py](../pipelines/src/pipelines/ingestion/stream_to_bronze.py) | Hai query ghi vào hai bảng có dùng chung checkpoint không? Vì sao không được dùng chung? |
| [ingestion/fx_rates.py](../pipelines/src/pipelines/ingestion/fx_rates.py) | Vì sao dùng `MERGE` chứ không `INSERT`? Backfill 1 năm thì chạy thế nào? |
| [run.py](../pipelines/src/pipelines/run.py) | Một entrypoint dùng chung cho local và EMR thì có lợi gì? |

## 4. Thực hành

```bash
make up WEEK=2
make simulate
make bronze
make fx START=2026-10-01
docker exec -it ecom-dp-trino-1 trino --catalog lake --execute \
  "SELECT source_table, op, count(*) FROM bronze.cdc_events GROUP BY 1,2 ORDER BY 1,2"
docker exec -it ecom-dp-trino-1 trino --catalog lake --execute \
  "SELECT event_type, count(*) FROM bronze.clickstream GROUP BY 1"
```

Kiểm chứng exactly-once:
1. Ghi lại `count(*)` của `bronze.clickstream`.
2. Chạy lại `make stream_to_bronze`, lúc này không có dữ liệu mới: count giữ nguyên.
3. Chạy `make simulate` thêm 1 phút rồi `make stream_to_bronze`: count tăng đúng bằng số message mới trên Kafka. So với `kafka-get-offsets` ở tuần 1.

Xem checkpoint:

```bash
docker exec ecom-dp-spark-1 ls /opt/spark/checkpoints/stream_to_bronze/clickstream/offsets
docker exec ecom-dp-spark-1 cat /opt/spark/checkpoints/stream_to_bronze/clickstream/offsets/0
```

Mất checkpoint (thí nghiệm có chủ đích):

```bash
docker exec ecom-dp-spark-1 rm -rf /opt/spark/checkpoints/stream_to_bronze/clickstream
make stream_to_bronze
```

Đếm lại: có trùng không? Đếm `count(DISTINCT event_id)` để so sánh. Ghi nhận rằng silver (ngày 3) sẽ khử chỗ trùng này.

Trong Spark UI (http://localhost:4040), xem tab **Structured Streaming**: input rate, processing rate, batch duration.

## 5. Lab tự làm

**Lab 2.1: Đo độ trễ end-to-end.**
- Thêm cột `kafka_ts` (timestamp của message Kafka, cột `timestamp` của Kafka source) vào `bronze.clickstream`:
  - Sửa DDL trong `tables.py` để `ALTER TABLE … ADD COLUMN` nếu cột chưa có.
  - Thêm cột vào `valid_events`.
- Viết query Trino tính p50 và p95 của:
  - `kafka_ts - event_ts` (client → Kafka)
  - `ingested_at - kafka_ts` (Kafka → bronze)
- Lưu kết quả và giải thích.

**Lab 2.2: Replay có kiểm soát.**
- Thêm tham số `--starting-offsets` cho `stream_to_bronze`: `earliest`, `latest`, hoặc JSON offset theo partition, chỉ có tác dụng khi chưa có checkpoint.
- Viết hướng dẫn replay lại 1 giờ dữ liệu, bằng `startingTimestamp` hoặc dùng `kafka-get-offsets --time` để lấy offset.

**Lab 2.3: Thêm nguồn batch mới.** Viết job `ingestion/holidays.py` lấy ngày lễ từ `https://date.nager.at/api/v3/PublicHolidays/<year>/<country>` cho 7 quốc gia của shop, rồi MERGE vào `bronze.public_holidays`. Job phải idempotent, có `--year`, và có unit test cho hàm parse.

## 6. Tự kiểm tra

1. `availableNow` khác `once` (đã deprecated) ở điểm nào?
2. Exactly-once của Structured Streaming cần những điều kiện gì ở source và ở sink?
3. Vì sao không được dùng chung checkpoint cho hai query?
4. Mất checkpoint thì có những hướng xử lý nào? Ưu nhược điểm của từng hướng?
5. Vì sao bronze CDC lưu `row_json` dạng chuỗi chứ không parse sẵn?

## 7. Hoàn thành khi

- [ ] Bronze có đủ 8 bảng nguồn và clickstream; DLQ rỗng hoặc đã giải thích được.
- [ ] Đã chứng minh chạy lại không tạo trùng, và mất checkpoint thì tạo trùng.
- [ ] Lab 2.1 có số đo độ trễ; Lab 2.3 job holidays chạy được.

## Đọc thêm

- [Structured Streaming Programming Guide](https://spark.apache.org/docs/3.5.3/structured-streaming-programming-guide.html)
- [Structured Streaming + Kafka Integration](https://spark.apache.org/docs/3.5.3/structured-streaming-kafka-integration.html)
- [Iceberg: Spark Structured Streaming](https://iceberg.apache.org/docs/latest/spark-structured-streaming/)
