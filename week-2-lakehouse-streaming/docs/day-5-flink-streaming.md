# Ngày 5: Stream processing với PyFlink

**Kết quả cuối ngày:** dashboard real-time có số liệu từng phút. Giỏ hàng bị bỏ được phát hiện bằng state và timer. Bạn chứng minh được Flink khôi phục từ checkpoint sau khi TaskManager bị kill.

## 1. Mục tiêu

- Event time, processing time và ingestion time; watermark và độ trễ cho phép.
- Window: tumbling, sliding (hop), session; window TVF trong Table API/SQL.
- Keyed state (`ValueState`), state TTL, timer theo event time: nền tảng của mọi logic streaming có trạng thái.
- Checkpoint, state backend RocksDB, exactly-once; source bị idle; sink upsert JDBC.
- Kết hợp Table API (khai báo) và DataStream API (thủ tục) trong cùng một job.

## 2. Lý thuyết

### 2.1 Thời gian và watermark

- Event `purchase` xảy ra lúc 10:00:05 nhưng đến lúc 10:02 vì mạng chập chờn. Window 10:00–10:01 phải chờ bao lâu?
- **Watermark** W(t) khẳng định: "không còn event nào có `event_ts < t`". Khai báo `WATERMARK FOR event_ts AS event_ts - INTERVAL '30' SECOND` nghĩa là chờ tối đa 30 giây cho event trễ.
- Event trễ hơn watermark bị bỏ khỏi window đã đóng. Simulator cố ý tạo event trễ tới 5 phút: hãy so số purchase trong Flink với silver (batch) để thấy chênh lệch. Đây là trade-off giữa độ trễ và độ đầy đủ.
- **Idle source:** partition không có dữ liệu sẽ giữ watermark đứng yên. `table.exec.source.idle-timeout = 30 s` cho phép bỏ qua partition rảnh.

### 2.2 Window

| Window | Ví dụ |
|---|---|
| Tumble 1 phút | KPI mỗi phút: `kpi_job` |
| Hop 5 phút, trượt 1 phút | Tỷ lệ chuyển đổi trượt (Lab 5.1) |
| Session gap 30 phút | Phiên người dùng; giỏ hàng bị bỏ là biến thể dùng timer |

### 2.3 State và timer

- `KeyedProcessFunction` theo `session_id`:
  - Mỗi event `add_to_cart` / `remove_from_cart` cập nhật `ValueState` (user, items, value, last_event_ms) và đặt lại **timer** = `last_event + 30 phút`.
  - Có `purchase` thì xoá state và timer.
  - Timer bắn mà giỏ vẫn còn hàng thì phát bản ghi `cart_abandoned`.
- **State TTL 6 giờ** chặn state phình mãi với các phiên không bao giờ kết thúc.
- Timer theo event time chỉ bắn khi **watermark** vượt qua. Không có event mới thì không có watermark, và timer không bắn. Đó là lý do bạn phải chạy simulator để thấy kết quả.

### 2.4 Checkpoint và exactly-once

- Mỗi 30 giây, Flink chụp state của mọi operator cùng offset Kafka (thuật toán Chandy–Lamport với barrier) vào `s3://checkpoints/flink`.
- Khi lỗi, Flink khôi phục state và offset từ checkpoint gần nhất rồi xử lý lại. Sink JDBC upsert theo primary key nên kết quả cuối cùng **hiệu quả bằng exactly-once**.
- `scan.startup.mode = group-offsets`: khi submit lại job, Flink tiếp tục từ offset đã commit của consumer group.

## 3. Đọc code

| File | Câu hỏi định hướng |
|---|---|
| [streaming/common.py](../pipelines/src/pipelines/streaming/common.py) | DDL nguồn khai báo watermark ở đâu? Định dạng `avro-confluent` cần gì? |
| [streaming/kpi_job.py](../pipelines/src/pipelines/streaming/kpi_job.py) | Doanh thu tính bằng `then(...)` thế nào? Sink upsert theo khoá nào? |
| [streaming/session_job.py](../pipelines/src/pipelines/streaming/session_job.py) | Vì sao bắt buộc phải `select` cột `event_ts` trước `to_data_stream`? Timer cũ bị xoá khi nào? |
| [docker/flink/Dockerfile](../docker/flink/Dockerfile) | Những connector jar nào được thêm, vì sao cần plugin S3? |

## 4. Thực hành

```bash
make up WEEK=2
make flink-jobs WEEK=2
```

Mở Flink UI ở http://localhost:8082. Hai job `kpi_1m` và `cart_abandoned` phải ở trạng thái RUNNING. Xem tab **Checkpoints** và **Watermarks**.

```bash
make simulate
docker exec ecom-dp-postgres-1 psql -U shop -d shop -c \
  "select window_start, active_sessions, add_to_cart, purchases, revenue from serving.kpi_1m order by 1 desc limit 5"
docker exec ecom-dp-postgres-1 psql -U shop -d shop -c \
  "select count(*), round(sum(cart_value)::numeric,2) from serving.cart_abandoned"
```

### Kill TaskManager để quan sát khôi phục

```bash
docker kill ecom-dp-flink-taskmanager-1
make up WEEK=2
```

Trong UI: job chuyển sang RESTARTING rồi RUNNING, và tab Checkpoints hiển thị "Restored from checkpoint". Đếm lại `serving.kpi_1m` cho các phút vừa qua: không có phút nào bị đếm đôi (upsert theo `window_start`).

### So sánh real-time và batch

```sql
-- Trino: purchase theo phút từ silver
SELECT date_trunc('minute', event_ts) m, count(*) FROM silver.clickstream
WHERE event_type = 'purchase' GROUP BY 1 ORDER BY 1 DESC LIMIT 10;
```

So với cột `purchases` của `serving.kpi_1m`. Phút nào lệch, và vì sao? Gợi ý: event trễ quá 30 giây.

## 5. Lab tự làm

**Lab 5.1: Conversion rate trượt.** Viết `streaming/conversion_job.py` dùng HOP window (5 phút, trượt 1 phút) tính `purchases / distinct sessions có product_view` vào bảng `serving.conversion_5m`. Bạn tự viết migration Alembic `0004` để tạo bảng.
- Chạy bằng `flink run -d -py …`.
- Kiểm tra: mỗi phút có một dòng mới, và các giá trị trong khoảng 0–1.

**Lab 5.2: Late data side output.** Bổ sung cho `kpi_job` một sink phụ đếm số event bị bỏ vì trễ.
- Gợi ý: dùng DataStream API với `side_output`. Hoặc đơn giản hơn: một query Table API so sánh `event_ts` với `CURRENT_WATERMARK(event_ts)`.
- Báo cáo tỷ lệ event trễ bị bỏ ứng với watermark 30 giây.
- Thử nới thành 2 phút và đo lại tỷ lệ event bị bỏ cùng độ trễ hiển thị.

**Lab 5.3: Thả giỏ hàng thành domain event.** Ngoài ghi vào Postgres, publish `cart_abandoned` lên Kafka topic `shop.cart_abandoned.v1` (định dạng JSON) để hệ thống email marketing tiêu thụ.
- Thêm topic vào `kafka-init`.
- Kiểm tra bằng console consumer.

## 6. Tự kiểm tra

1. Watermark 30 giây đánh đổi điều gì?
2. Vì sao timer theo event time không bắn khi không có event mới?
3. State TTL giải quyết vấn đề gì? Nếu đặt TTL ngắn hơn 30 phút thì sao?
4. Exactly-once trong Flink cần những điều kiện gì ở source và sink?
5. Khi nào dùng Table API, khi nào dùng DataStream API?

## 7. Hoàn thành khi

- [ ] Hai job RUNNING; `serving.kpi_1m` cập nhật mỗi phút.
- [ ] Đã quan sát khôi phục từ checkpoint sau khi kill TaskManager.
- [ ] Lab 5.1 chạy được; Lab 5.2 có số liệu tỷ lệ trễ.

## Đọc thêm

- [Flink: Timely stream processing](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/time/)
- [Flink: Window TVF](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sql/queries/window-tvf/)
- [PyFlink DataStream: Process function](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/python/datastream/operators/process_function/)
- [Flink: Checkpointing](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/checkpointing/)
