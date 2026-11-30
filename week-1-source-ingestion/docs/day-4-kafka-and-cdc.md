# Ngày 4: Kafka chuyên sâu và CDC với Debezium

**Kết quả cuối ngày:** mọi thay đổi trong Postgres đều xuất hiện trên Kafka trong vài giây. Bạn đo được consumer lag, hiểu replication slot nguy hiểm ở đâu, và tự viết được consumer có commit offset thủ công.

## 1. Mục tiêu

- Kafka: topic, partition, offset, replication, ISR, retention, compaction.
- Producer: `acks`, idempotence, batching (`linger.ms`), nén, thứ tự theo key.
- Consumer group: rebalance, commit offset, lag, at-least-once và exactly-once.
- Postgres logical decoding: WAL, publication, replication slot, plugin `pgoutput`.
- Debezium: snapshot mode, event envelope (`before`, `after`, `op`, `source.lsn`), outbox event router.

## 2. Lý thuyết

### 2.1 Mô hình của Kafka

- **Topic** gồm nhiều **partition**. Mỗi partition là một log append-only có thứ tự. Thứ tự chỉ được đảm bảo **trong một partition**, nên mọi event cùng key (`session_id`, `order_id`) phải vào cùng partition.
- **Replication factor** và **min.insync.replicas**: với `acks=all`, RF=3 và min ISR=2, mất một broker vẫn không mất dữ liệu đã được xác nhận. Local chỉ có 1 broker nên RF=1. Ghi nhớ điều này khi lên production (MSK).
- **Retention** (giữ N ngày) và **compaction** (giữ bản ghi mới nhất theo key). Topic CDC có thể compact để làm "bảng" trạng thái; bronze thì cần lịch sử nên ta dùng retention.

### 2.2 Producer

| Cấu hình | Giá trị trong shop-api | Ý nghĩa |
|---|---|---|
| `enable.idempotence` | true | Broker khử trùng khi producer retry, không sinh bản ghi đúp |
| `acks` | all | Chỉ xác nhận khi đủ ISR đã ghi |
| `linger.ms` | 20 | Chờ tối đa 20 ms để gom batch: tăng throughput, đổi lấy chút độ trễ |
| `compression.type` | zstd | Nén theo batch, giảm băng thông và dung lượng đĩa |

### 2.3 Consumer group và semantics

- Mỗi partition được giao cho đúng một consumer trong group. Thêm consumer vượt quá số partition thì consumer thừa ngồi không.
- **Lag** = offset cuối của partition trừ offset đã commit. Lag tăng nghĩa là consumer không theo kịp. Đây là metric số 1 cần giám sát.
- Commit **sau** khi xử lý cho at-least-once, có thể trùng nên phía đích phải idempotent. Commit **trước** khi xử lý cho at-most-once, có thể mất. Exactly-once thực tế đạt được khi kết hợp transaction của Kafka với sink idempotent hoặc transactional (Iceberg + checkpoint ở tuần 2).

### 2.4 CDC từ Postgres

- Mọi thay đổi được ghi vào **WAL** trước. Khi `wal_level=logical`, Postgres giải mã WAL thành thay đổi theo dòng.
- **Publication** chọn bảng nào được phát. **Replication slot** ghi nhớ vị trí consumer đã đọc tới.
- ⚠️ Slot không có ai đọc sẽ **giữ WAL mãi mãi** và có thể làm đầy đĩa của database production. Luôn giám sát `pg_replication_slots` (tuần 4 có alarm `OldestReplicationSlotLag`).
- **Debezium:**
  - Snapshot ban đầu (`op = r`), sau đó stream thay đổi (`c`, `u`, `d`).
  - Envelope có `before`/`after` và `source.lsn`. LSN tăng đơn điệu, dùng để sắp thứ tự khi merge ở tuần 2.
  - Connector `shop-cdc` phát mỗi bảng ra một topic `shop.public.<table>`.
  - Connector `shop-outbox` dùng SMT **EventRouter**: biến mỗi dòng outbox thành domain event trên topic `shop.events.order`, key là `aggregateid`.

### 2.5 CDC và polling

| | Polling (`WHERE updated_at > ?`) | Log-based CDC |
|---|---|---|
| Bắt được DELETE | Không | Có |
| Bắt được mọi trạng thái trung gian | Không (chỉ thấy trạng thái lúc poll) | Có |
| Tải lên OLTP | Truy vấn định kỳ | Đọc WAL, rất nhẹ |
| Độ phức tạp vận hành | Thấp | Slot, connector, schema change |

## 3. Đọc code

| File | Câu hỏi định hướng |
|---|---|
| [kafka-connect/connectors/shop-cdc.json](../docker/kafka-connect/connectors/shop-cdc.json) | `decimal.handling.mode=string` để làm gì? `snapshot.mode=initial` nghĩa là gì? |
| [kafka-connect/connectors/shop-outbox.json](../docker/kafka-connect/connectors/shop-outbox.json) | Topic đích được đặt tên thế nào? Header `eventType` lấy từ đâu? |
| [docker/compose.yml → kafka, kafka-init, connect-init](../docker/compose.yml) | Vì sao tắt `auto.create.topics`? Ai tạo topic CDC? |
| [sinks/kafka.py](../apps/shop-api/src/shop_api/sinks/kafka.py) | `poll(0)` dùng để làm gì? Khi nào `flush`? |

## 4. Thực hành

### 4.1 Topic, partition, offset

```bash
docker exec ecom-dp-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic shop.clickstream.v1
docker exec ecom-dp-kafka-1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic shop.public.orders
```

Trên Git Bash/Windows, đặt `export MSYS_NO_PATHCONV=1` trước các lệnh có đường dẫn `/opt/...`.

### 4.2 Trạng thái connector và slot

```bash
curl -s "localhost:8083/connectors?expand=status" | python -m json.tool
docker exec -it ecom-dp-postgres-1 psql -U shop -d shop -c \
  "SELECT slot_name, active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) AS lag FROM pg_replication_slots;"
```

### 4.3 Nhìn thấy một thay đổi chạy qua CDC

```bash
docker exec -it ecom-dp-kafka-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic shop.public.customers --property print.key=true
```

Ở terminal khác, đổi hạng thành viên của một khách:

```bash
CID=$(docker exec ecom-dp-postgres-1 psql -U shop -d shop -tAc "select customer_id from customers limit 1")
curl -s -X PATCH localhost:8000/customers/$CID -H 'Content-Type: application/json' -d '{"loyalty_tier":"gold"}'
```

Mong đợi: một message có `"op":"u"`. `before.loyalty_tier` là giá trị cũ (nhờ `REPLICA IDENTITY FULL`), `after.loyalty_tier` là `gold`.

### 4.4 Domain event từ outbox

Đặt một đơn trên web, rồi:

```bash
docker exec ecom-dp-kafka-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic shop.events.order --from-beginning --max-messages 2 --property print.headers=true
```

### 4.5 Consumer lag

Lag của group `connect-cluster` và group của Flink (tuần 2) đều xem được bằng lệnh:

```bash
docker exec ecom-dp-kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --all-groups --describe
```

### 4.6 Slot giữ WAL

```bash
curl -s -X PUT localhost:8083/connectors/shop-cdc/pause
make simulate
```

Xem lại query slot ở 4.2: lag tăng dần. Sau đó resume:

```bash
curl -s -X PUT localhost:8083/connectors/shop-cdc/resume
```

## 5. Lab tự làm

**Lab 4.1: Consumer có kiểm soát offset.** Viết `week-1-source-ingestion/labs/order_events_consumer.py` dùng `confluent_kafka.Consumer`:
- `group.id = order-stats`, `enable.auto.commit = false`.
- Đọc `shop.events.order`, đếm số event theo header `eventType`, in ra mỗi 10 giây.
- Commit offset **sau** khi xử lý xong mỗi batch (`consumer.commit(asynchronous=False)`).
- Xử lý tín hiệu Ctrl+C: `consumer.close()` để rời group gọn gàng.

Kiểm tra:
- Chạy 2 instance cùng lúc. Lệnh `kafka-consumer-groups --describe --group order-stats` cho thấy mỗi instance giữ partition riêng.
- Tắt một instance: instance còn lại nhận hết partition (rebalance).

**Lab 4.2: CDC cho bảng review.**
- Áp dụng thay đổi `table.include.list` từ Lab 2.1:
  ```bash
  docker compose --project-directory . -f week-1-source-ingestion/docker/compose.yml up -d connect-init
  ```
- Tạo một review và kiểm tra topic `shop.public.product_reviews`.
- Giải thích vì sao connector không cần restart mà vẫn nhận bảng mới (gợi ý: `PUT /config` và `publication.autocreate.mode=filtered`).

**Lab 4.3: Thứ tự theo key.** Viết script gửi 1000 event của cùng `session_id` với số thứ tự tăng dần, rồi xác nhận tất cả nằm trong **một** partition và đúng thứ tự. Sau đó lặp lại với key ngẫu nhiên và mô tả hiện tượng quan sát được.

## 6. Tự kiểm tra

1. `acks=all` với `min.insync.replicas=1` thì đảm bảo được gì?
2. Vì sao không thể có 2 consumer cùng group đọc một partition?
3. Lag tăng đều, CPU consumer thấp. Có thể do đâu?
4. Replication slot bị bỏ quên gây hậu quả gì? Bạn giám sát nó thế nào?
5. Outbox event và CDC của bảng `orders` khác nhau ở điểm nào? Khi nào dùng cái nào?

## 7. Hoàn thành khi

- [ ] Hai connector đều `RUNNING`, quan sát được event `op = u` có ảnh before/after.
- [ ] Đã thấy lag của slot tăng khi pause connector và giảm khi resume.
- [ ] Lab 4.1 demo được rebalance; Lab 4.2 có topic review.

## Đọc thêm

- [Kafka documentation: Design](https://kafka.apache.org/documentation/#design)
- [Debezium PostgreSQL connector](https://debezium.io/documentation/reference/3.0/connectors/postgresql.html)
- [Debezium Outbox Event Router](https://debezium.io/documentation/reference/3.0/transformations/outbox-event-router.html)
- [PostgreSQL logical decoding](https://www.postgresql.org/docs/16/logicaldecoding.html)
