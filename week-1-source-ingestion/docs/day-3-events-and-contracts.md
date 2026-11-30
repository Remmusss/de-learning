# Ngày 3: Clickstream, data contract và Schema Registry

**Kết quả cuối ngày:** bạn hiểu đường đi của một event từ trình duyệt tới Kafka, biết vì sao event cần contract, và tự tiến hoá schema được mà không làm vỡ consumer.

## 1. Mục tiêu

- Thiết kế event: định danh, thời gian, khoá phân vùng, idempotency.
- Phân biệt event time với ingestion time; xử lý event trễ và trùng.
- Avro, wire format của Confluent, Schema Registry và các chế độ compatibility.
- Validate tại biên (Pydantic) và đưa dữ liệu hỏng vào DLQ thay vì làm sập pipeline.

## 2. Lý thuyết

### 2.1 Giải phẫu một event tốt

| Trường | Lý do tồn tại |
|---|---|
| `event_id` (UUID do client sinh) | Khoá idempotency. Retry hay gửi trùng đều khử được ở tầng silver |
| `event_type` | Phân loại hành vi, dùng tập giá trị đóng (enum ở Pydantic) |
| `session_id` | Khoá phân vùng: mọi event của một phiên vào cùng partition, nên giữ đúng thứ tự |
| `event_ts` | Thời điểm xảy ra ở client (event time). Có thể sai đồng hồ hoặc đến trễ |
| `received_ts` | Thời điểm server nhận (ingestion time). Đáng tin, dùng cho incremental load |
| `user_id` (nullable) | Khách vãng lai chưa có id; sau khi đăng nhập thì "stitch" lại theo session |

Event trễ là bình thường: mobile mất mạng, tab ngủ, batch gửi muộn. Pipeline phải **chịu được** chúng (watermark ở tuần 2) chứ không giả định dữ liệu đến đúng thứ tự.

### 2.2 Vì sao cần data contract

Không có contract thì frontend đổi `price` thành chuỗi `"19.99"` và pipeline vỡ lúc 2 giờ sáng. Contract là thoả thuận giữa producer và consumer về:
- schema
- ngữ nghĩa
- SLA
- người sở hữu

Ở đây contract được thực thi bằng:
- **Pydantic** ở API ([schemas.py](../apps/shop-api/src/shop_api/schemas.py)): từ chối request sai ngay tại biên (HTTP 422).
- **Avro + Schema Registry**: producer không được ghi bằng schema chưa đăng ký (`auto.register.schemas = false`). Consumer luôn biết schema để đọc.

### 2.3 Avro và wire format

- Avro là định dạng nhị phân theo dòng, nhỏ gọn, có schema. Lý tưởng cho message; Parquet thì dành cho phân tích.
- Wire format của Confluent: 1 byte magic (`0x00`), 4 byte schema id, rồi payload Avro. Consumer đọc schema id, lấy schema từ registry rồi giải mã. Tuần 2, Spark sẽ cắt 5 byte đầu trước khi gọi `from_avro`.
- Union `["null", "string"]` kèm `"default": null` là cách khai báo trường tuỳ chọn.

### 2.4 Compatibility

| Chế độ | Ai nâng cấp trước | Thay đổi được phép |
|---|---|---|
| BACKWARD (đang dùng) | Consumer | Xoá trường; thêm trường **có default** |
| FORWARD | Producer | Thêm trường; xoá trường có default |
| FULL | Bất kỳ | Chỉ thêm/xoá trường có default |
| NONE | — | Tự chịu rủi ro |

Thêm trường bắt buộc không có default sẽ bị registry từ chối. Đó là lớp bảo vệ bạn muốn có.

### 2.5 Dead-letter queue

Message không serialize được (vi phạm schema) đi vào `shop.clickstream.dlq` kèm lý do, thay vì làm crash API hoặc mất im lặng. DLQ phải có người theo dõi: tuần 4 có alert khi DLQ tăng.

## 3. Đọc code

| File | Câu hỏi định hướng |
|---|---|
| [contracts/clickstream_event.avsc](../contracts/clickstream_event.avsc) | Vì sao `event_ts` là `long` với `logicalType: timestamp-millis`? |
| [schemas.py → ClickEvent](../apps/shop-api/src/shop_api/schemas.py) | `to_record()` thêm trường gì? Vì sao trường đó do server gán? |
| [sinks/kafka.py](../apps/shop-api/src/shop_api/sinks/kafka.py) | Khi nào event vào DLQ? Key của message là gì? |
| [cli.py → register_schemas](../apps/shop-api/src/shop_api/cli.py) | Ai được phép đăng ký schema? Vì sao không để producer tự đăng ký? |
| [shop-web/src/lib/tracking.ts](../apps/shop-web/src/lib/tracking.ts) | Batch theo kích thước hay thời gian? Vì sao dùng `keepalive` khi tab ẩn? |
| [simulator/behavior.py](../apps/simulator/src/simulator/behavior.py) | Event trễ và trùng được tạo thế nào? |

## 4. Thực hành

```bash
curl -s localhost:8081/subjects
curl -s localhost:8081/subjects/shop.clickstream.v1-value/versions/latest | python -m json.tool
curl -s localhost:8081/config
```

Gửi một event hợp lệ và một event sai:

```bash
curl -s -X POST localhost:8000/events -H 'Content-Type: application/json' -d '{"events":[{"event_id":"8b8f3c6e-6a59-4a77-9a2b-0b0c9b7a0001","event_type":"page_view","session_id":"manual-session-01","page":"/","event_ts":"2026-11-30T10:00:00Z"}]}'
curl -s -X POST localhost:8000/events -H 'Content-Type: application/json' -d '{"events":[{"event_id":"x","event_type":"hover","session_id":"s","page":"/","event_ts":"bad"}]}'
```

Mong đợi: request đầu trả `{"accepted":1}`; request thứ hai trả HTTP 422 kèm danh sách lỗi theo từng trường.

Đọc message bằng consumer có hiểu Avro, chạy bên trong container registry:

```bash
docker exec -it ecom-dp-schema-registry-1 kafka-avro-console-consumer \
  --bootstrap-server kafka:9092 --topic shop.clickstream.v1 --from-beginning --max-messages 3 \
  --property schema.registry.url=http://localhost:8081 --property print.key=true
```

Thử một thay đổi không tương thích: thêm một trường bắt buộc không có default rồi hỏi registry xem có tương thích không:

```bash
python - <<'EOF'
import json, urllib.request
s = json.load(open("week-1-source-ingestion/contracts/clickstream_event.avsc"))
s["fields"].append({"name": "device_type", "type": "string"})
req = urllib.request.Request("http://localhost:8081/compatibility/subjects/shop.clickstream.v1-value/versions/latest",
    data=json.dumps({"schema": json.dumps(s)}).encode(), headers={"Content-Type": "application/vnd.schemaregistry.v1+json"})
print(urllib.request.urlopen(req).read().decode())
EOF
```

Mong đợi: `{"is_compatible":false}`. Trường mới không có default nên vi phạm BACKWARD.

## 5. Lab tự làm

**Lab 3.1: Tiến hoá schema an toàn.** Thêm trường `device_type` (`mobile|desktop|tablet`) vào clickstream.
1. Sửa `clickstream_event.avsc` để có union `["null","string"]` kèm `default: null`.
2. Thêm `device_type: Literal[...] | None = None` vào `ClickEvent`.
3. Cập nhật `tracking.ts` để suy ra `device_type` từ `navigator.userAgent` (đơn giản là đủ).
4. Chạy `make schemas`: subject phải có version 2. Kiểm tra bằng `curl localhost:8081/subjects/shop.clickstream.v1-value/versions`.
5. Đăng ký xong thì rebuild shop-api và gửi event có `device_type`. Kafka UI phải hiển thị trường mới. Consumer cũ (đọc bằng schema v1) vẫn chạy bình thường.

**Lab 3.2: Theo dõi DLQ.**
- Gây lỗi serialization có chủ đích: ví dụ sửa tạm `to_record()` để `price` thành chuỗi, rồi gửi event.
- Đọc DLQ:
  ```bash
  docker exec -it ecom-dp-kafka-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic shop.clickstream.dlq --from-beginning
  ```
- Giải thích nội dung lỗi rồi hoàn tác.

**Lab 3.3: Event hành vi mới.**
- Thêm event `wishlist_add` theo đủ chuỗi: Pydantic `EventType`, frontend (nút trên trang sản phẩm), simulator (xác suất 10%).
- Sau đó trả lời: có cần đổi schema Avro không? Vì sao?

## 6. Tự kiểm tra

1. Vì sao partition key là `session_id` mà không phải `event_id`?
2. Event time và ingestion time: dùng cái nào để tính "doanh thu theo phút", cái nào để load incremental?
3. BACKWARD compatibility cho phép những gì? Vì sao project chọn chế độ này?
4. Vì sao không để producer tự đăng ký schema ở môi trường production?
5. DLQ khác log lỗi ở điểm nào?

## 7. Hoàn thành khi

- [ ] Đọc được message Avro bằng console consumer.
- [ ] Schema v2 có `device_type` đã đăng ký; event mới vào Kafka đúng.
- [ ] Đã quan sát được message trong DLQ (Lab 3.2).
- [ ] Event `wishlist_add` chạy đủ chuỗi.

## Đọc thêm

- [Confluent: Schema evolution and compatibility](https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html)
- [Avro specification](https://avro.apache.org/docs/1.11.1/specification/)
- [Data contracts (Chad Sanderson)](https://dataproducts.substack.com/p/an-engineers-guide-to-data-contracts)
