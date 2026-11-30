# Ngày 2: Thiết kế OLTP, index, transaction và outbox

**Kết quả cuối ngày:** bạn giải thích được từng dòng DDL trong migration, chứng minh checkout không bán quá số tồn kho khi chạy song song, và tự thêm được tính năng review sản phẩm có migration, index và test.

## 1. Mục tiêu

- Chuẩn hoá đến 3NF, chọn khoá, ràng buộc toàn vẹn ở tầng database.
- Chọn đúng loại index: B-tree, composite, partial, covering (`INCLUDE`), expression index.
- MVCC, các isolation level, row lock (`SELECT … FOR UPDATE`), deadlock và cách tránh.
- Outbox pattern: phát event nhất quán với transaction mà không cần distributed transaction.
- Migration có version (Alembic), trigger `updated_at`, `REPLICA IDENTITY` chuẩn bị cho CDC.

## 2. Lý thuyết

### 2.1 Chuẩn hoá và ràng buộc

- **3NF:** mọi cột không khoá phụ thuộc vào "khoá, toàn bộ khoá, và chỉ khoá". Ví dụ `orders` không chứa tên khách; tên khách nằm ở `customers`.
- **Ràng buộc ở database** là tuyến phòng thủ cuối: `CHECK (quantity > 0)`, `CHECK (total_amount = subtotal + shipping_fee)`, `UNIQUE (lower(email))`, foreign key. Code ứng dụng có bug thì database vẫn chặn được dữ liệu bẩn, và các tầng sau (silver, marts) sẽ ít phải đoán hơn.
- **Surrogate key (UUID) và natural key (sku, email):** dùng UUID làm PK để không lộ thứ tự và dễ sinh ở client; natural key vẫn có `UNIQUE`.

### 2.2 Index

| Loại | Ví dụ trong project | Khi nào dùng |
|---|---|---|
| Composite | `orders (customer_id, created_at DESC)` | Lọc theo cột đầu, sắp xếp theo cột sau ("lịch sử đơn của khách") |
| Partial | `orders (status, created_at) WHERE status IN ('pending','paid','shipped')` | Chỉ index tập con hay truy vấn, nhỏ và nhanh hơn |
| Covering | `products (category_id) INCLUDE (name, price_usd) WHERE is_active` | Index-only scan, không cần đọc heap |
| Expression | `customers (lower(email))` | Tìm kiếm không phân biệt hoa thường |
| Unique partial | `addresses (customer_id) WHERE is_default` | Mỗi khách chỉ có một địa chỉ mặc định |

Index không miễn phí: mỗi lần ghi đều phải cập nhật index, và index chiếm RAM. Đo bằng `EXPLAIN (ANALYZE, BUFFERS)` và `pg_stat_statements`, đừng đoán.

### 2.3 MVCC, isolation và lock

- Postgres dùng **MVCC**: người đọc không chặn người ghi. Mỗi transaction thấy một snapshot.
- **Read Committed** (mặc định): mỗi câu lệnh thấy dữ liệu đã commit tại thời điểm câu lệnh bắt đầu. Kịch bản kinh điển: hai request cùng đọc `quantity = 1`, cùng trừ đi 1, và bạn bán âm kho (lost update).
- Có hai cách sửa:
  - `SELECT … FOR UPDATE` khoá dòng tồn kho trong transaction. Đây là cách project dùng.
  - `SERIALIZABLE` và retry khi gặp lỗi serialization.
- **Deadlock:** A khoá sản phẩm X rồi chờ Y, trong khi B khoá Y rồi chờ X. Cách tránh là luôn khoá theo **cùng một thứ tự**. Xem `order_by(Inventory.product_id)` trong `services.checkout`.

### 2.4 Outbox pattern

Vấn đề "dual write": ghi DB xong rồi publish Kafka. Nếu bước publish lỗi thì hai hệ thống lệch nhau. Đảo thứ tự cũng lệch, chỉ là theo chiều ngược lại.

Outbox giải quyết bằng cách ghi event vào bảng `outbox` **trong cùng transaction** với đơn hàng. Debezium đọc WAL của bảng `outbox` rồi publish lên topic `shop.events.order`. Kết quả là event tồn tại khi và chỉ khi đơn hàng tồn tại.

### 2.5 Chuẩn bị cho CDC ngay từ thiết kế

- Mọi bảng có `created_at` và `updated_at` (trigger tự cập nhật). Tầng analytics cần chúng cho incremental load.
- `REPLICA IDENTITY FULL` với `customers` và `products` giúp WAL chứa đủ ảnh "before" khi update/delete, phục vụ audit và SCD.
- Không dùng generated column cho dữ liệu cần CDC: Postgres < 18 không publish generated column qua logical replication.

## 3. Đọc code

| File | Câu hỏi định hướng |
|---|---|
| [alembic/versions/0001_initial.py](../apps/shop-api/alembic/versions/0001_initial.py) | Ràng buộc nào bảo vệ tổng tiền? Index nào hỗ trợ trang "đơn đang xử lý"? |
| [src/shop_api/services.py](../apps/shop-api/src/shop_api/services.py) | Trong `checkout`, những dòng nào bị khoá, theo thứ tự nào? Outbox được ghi ở bước nào? |
| [src/shop_api/routers/carts.py](../apps/shop-api/src/shop_api/routers/carts.py) | `INSERT … ON CONFLICT DO UPDATE` giải quyết race condition gì khi thêm cùng sản phẩm hai lần? |
| [tests/test_integration.py](../apps/shop-api/tests/test_integration.py) | Test nào chứng minh hủy đơn thì hoàn kho? |

## 4. Thực hành

### 4.1 Chạy test và đọc plan

```bash
make test-integration
docker exec -it ecom-dp-postgres-1 psql -U shop -d shop
```

```sql
EXPLAIN (ANALYZE, BUFFERS)
SELECT order_id, status FROM orders
WHERE customer_id = (SELECT customer_id FROM customers LIMIT 1)
ORDER BY created_at DESC LIMIT 10;

EXPLAIN ANALYZE
SELECT name, price_usd FROM products WHERE category_id = 2 AND is_active;
```

Mong đợi:
- Câu đầu dùng `ix_orders_customer_created`.
- Câu sau dùng `ix_products_category_active` (Index Scan hoặc Bitmap Scan; với dữ liệu nhỏ planner có thể chọn Seq Scan). Chạy `SET enable_seqscan = off;` để ép planner dùng index, rồi giải thích vì sao planner không phải lúc nào cũng chọn index.

### 4.2 Quan sát lock bằng hai phiên psql

Phiên A:

```sql
BEGIN;
SELECT quantity FROM inventory ORDER BY product_id LIMIT 1 FOR UPDATE;
```

Phiên B, chạy cùng câu lệnh: phiên này bị treo. Mở phiên C:

```sql
SELECT pid, wait_event_type, wait_event, left(query, 60)
FROM pg_stat_activity WHERE datname = 'shop' AND state <> 'idle';
```

Sau đó `COMMIT` ở phiên A và quan sát phiên B chạy tiếp.

### 4.3 Kiểm chứng outbox

```sql
SELECT type, count(*) FROM outbox GROUP BY 1;
SELECT payload->>'status', payload->'items'->0 FROM outbox ORDER BY created_at DESC LIMIT 3;
```

### 4.4 Top query tốn tài nguyên

```sql
SELECT calls, round(mean_exec_time::numeric, 2) AS ms, left(query, 80)
FROM pg_stat_statements ORDER BY total_exec_time DESC LIMIT 10;
```

## 5. Lab tự làm

**Lab 2.1: Review sản phẩm (end-to-end trong OLTP).**

1. Tạo migration `0003_product_reviews.py` cho bảng `product_reviews`:
   - Cột: `review_id uuid PK`, `product_id`, `customer_id`, `rating smallint CHECK 1..5`, `body text`, `created_at`, `updated_at`, kèm trigger `updated_at`.
   - Mỗi khách chỉ review một sản phẩm một lần.
   - Chỉ khách đã mua sản phẩm (đơn `delivered`) mới được review. Ràng buộc này kiểm ở tầng service; giải thích vì sao không làm được bằng `CHECK`.
2. Thêm index phục vụ "10 review mới nhất của sản phẩm".
3. Thêm endpoint `POST /products/{id}/reviews` và `GET /products/{id}/reviews`.
4. Viết integration test trong `tests/test_integration.py` cho 3 trường hợp:
   - Review hợp lệ được chấp nhận.
   - Review lần hai của cùng khách bị từ chối với `409`.
   - Khách chưa mua bị từ chối với `403`.
5. Kiểm tra:
   ```bash
   docker compose --project-directory . -f week-1-source-ingestion/docker/compose.yml up -d --build shop-api
   make test-integration
   ```
   Thêm `public.product_reviews` vào `table.include.list` của [shop-cdc.json](../docker/kafka-connect/connectors/shop-cdc.json). Bạn sẽ dùng nó ở Ngày 4.

**Lab 2.2: Chứng minh lost update.** Viết script Python mở 20 thread cùng checkout sản phẩm có `quantity = 5`, mỗi thread mua 1:
- Với code hiện tại, chỉ đúng 5 đơn thành công.
- Tạm bỏ `with_for_update` ở `services.checkout`, chạy lại và quan sát tồn kho. Có âm không? Vì sao `CHECK (quantity >= 0)` vẫn cứu bạn, nhưng với lỗi khác (không phải số đơn đúng)?
- Hoàn tác thay đổi sau khi làm xong.

## 6. Tự kiểm tra

1. Covering index khác composite index ở điểm nào?
2. Read Committed có ngăn được lost update không? Repeatable Read thì sao?
3. Vì sao phải khoá các dòng tồn kho theo thứ tự `product_id`?
4. Outbox khác "publish sau khi commit" ở điểm nào? Nếu Debezium chết 1 giờ thì sao?
5. `REPLICA IDENTITY FULL` có giá nào phải trả?

## 7. Hoàn thành khi

- [ ] Đọc được plan và chỉ ra index được dùng.
- [ ] Đã tái hiện lock chờ giữa hai phiên psql.
- [ ] Lab 2.1 pass test; bảng review có trong CDC config.
- [ ] Lab 2.2 có số liệu trước/sau.

## Đọc thêm

- [PostgreSQL: Transaction Isolation](https://www.postgresql.org/docs/16/transaction-iso.html)
- [PostgreSQL: Indexes](https://www.postgresql.org/docs/16/indexes.html)
- [Transactional outbox (microservices.io)](https://microservices.io/patterns/data/transactional-outbox.html)
- Kleppmann, *Designing Data-Intensive Applications*, chương 7.
