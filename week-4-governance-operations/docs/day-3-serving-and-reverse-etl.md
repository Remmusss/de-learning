# Ngày 3: Serving dữ liệu và reverse ETL

**Kết quả cuối ngày:** vòng dữ liệu khép kín. Hành vi mua sắm trở thành phân khúc RFM, phân khúc được đẩy ngược vào database của shop, và storefront hiển thị gợi ý sản phẩm. Admin dashboard đọc số liệu real-time và số liệu theo ngày.

## 1. Mục tiêu

- Các mẫu serving: truy vấn trực tiếp warehouse, bảng tổng hợp sẵn, kho real-time (DynamoDB / Postgres), cache (Redis), semantic layer.
- Chọn đường phục vụ theo yêu cầu độ trễ và độ tươi.
- Reverse ETL: đồng bộ diff, idempotent, không xoá sạch khi nguồn rỗng; khác với ETL ở hướng đi và SLA.
- Thiết kế API phục vụ dữ liệu: timeout, cache TTL, contract với frontend.

## 2. Lý thuyết

### 2.1 Mỗi câu hỏi một đường phục vụ

| Câu hỏi | Độ tươi | Đường phục vụ | Code |
|---|---|---|---|
| "Phút vừa rồi có bao nhiêu phiên?" | giây | Flink → `serving.kpi_1m` (local) / Lambda → DynamoDB (AWS) | `analytics_store.realtime_kpis` |
| "Doanh thu 30 ngày qua?" | 30 phút | dbt `agg_daily_sales` → Trino / Athena + Redis 5 phút | `/analytics/daily-sales` |
| "Gợi ý gì cho khách này?" | vài giờ | dbt → reverse ETL → Postgres `serving.customer_segments` | `/recommendations/{id}` |

Đừng để trang web gọi Athena mỗi lần khách mở trang. Hãy đưa dữ liệu tới **gần ứng dụng**: Postgres, DynamoDB, cache.

### 2.2 Reverse ETL đúng cách

- **Upsert theo khoá** và chỉ ghi khi giá trị đổi (`WHERE … IS DISTINCT FROM …`). Như vậy không sinh WAL hay CDC thừa vào chính OLTP.
- **Xoá dòng không còn trong nguồn**, nhưng **bỏ qua cả lần sync nếu mart rỗng**. Mart rỗng thường là dấu hiệu pipeline lỗi, không phải "mọi khách đều rời đi".
- Chạy theo asset `MARTS`: dữ liệu mới có thì mới đồng bộ.
- Bảng đích nằm ở schema `serving` riêng, không đụng tới bảng giao dịch.

### 2.3 Logic gợi ý

`mart_customer_segments`:
- RFM chia ngũ phân vị (`ntile(5)`) thành 5 phân khúc.
- Gợi ý là top sản phẩm 30 ngày trong department khách chi nhiều nhất, loại sản phẩm khách đã mua.

Đây là baseline đơn giản và minh bạch. Mô hình ML có thể thay thế sau mà không đổi đường phục vụ.

## 3. Đọc code

| File | Câu hỏi định hướng |
|---|---|
| [activation/src/activation/segments_to_postgres.py](../activation/src/activation/segments_to_postgres.py) | Nhánh Athena đọc kết quả có phân trang thế nào? Vì sao `UPSERT` có điều kiện `WHERE`? |
| [dags/reverse_etl.py](../dags/reverse_etl.py) | Vì sao import `activation` bên trong hàm? |
| [week-3 marts/marketing/mart_customer_segments.sql](../../week-3-modeling-orchestration/dbt/ecom/models/marts/marketing/mart_customer_segments.sql) | `slice(array_agg(... ORDER BY ...), 1, 5)` làm gì? |
| [week-1 routers/analytics.py](../../week-1-source-ingestion/apps/shop-api/src/shop_api/routers/analytics.py), [analytics_store.py](../../week-1-source-ingestion/apps/shop-api/src/shop_api/analytics_store.py) | Cache áp dụng cho endpoint nào? Warehouse nào được chọn theo môi trường? |
| [week-1 shop-web pages/Admin.tsx](../../week-1-source-ingestion/apps/shop-web/src/pages/Admin.tsx), [Catalog.tsx](../../week-1-source-ingestion/apps/shop-web/src/pages/Catalog.tsx) | Frontend dùng 3 đường phục vụ như thế nào? |

shop-api và shop-web được viết từ tuần 1 nhưng chỉ có dữ liệu để phục vụ từ tuần này. Đó là lý do phần analytics của chúng được học ở đây.

## 4. Thực hành

```bash
make up WEEK=4
make pipeline
docker exec ecom-dp-postgres-1 psql -U shop -d shop -c \
  "select segment, count(*), round(avg(monetary_usd),2) from serving.customer_segments group by 1 order by 2 desc"
CID=$(docker exec ecom-dp-postgres-1 psql -U shop -d shop -tAc "select customer_id from serving.customer_segments limit 1")
curl -s localhost:8000/recommendations/$CID | python -m json.tool | head -20
curl -s "localhost:8000/analytics/daily-sales?days=7"
curl -s "localhost:8000/analytics/realtime?minutes=5"
```

Mở http://localhost:5173/admin để xem dashboard. Sau đó lấy `customer_id` ở trên, mở DevTools và chạy:

```js
localStorage.setItem("ecom.customer", JSON.stringify({customer_id: "<CID>", email: "x", full_name: "x", country_code: "SG", currency: "SGD"}))
```

Reload trang chủ: khối "Picked for you" xuất hiện.

Kiểm chứng cache: gọi `/analytics/daily-sales` hai lần và so thời gian phản hồi; `redis-cli KEYS 'daily-sales:*'` trong container redis.

Kiểm chứng an toàn: tạm đổi query trong `segments_to_postgres` để trả rỗng, chạy `make reverse-etl`. Log có dòng "skipping sync" và bảng không bị xoá. Hoàn tác sau khi xem.

## 5. Lab tự làm

**Lab 3.1: Endpoint giỏ hàng bị bỏ.**
- Thêm `GET /analytics/abandoned-carts?hours=24` đọc `serving.cart_abandoned` (dữ liệu từ Flink ở tuần 2).
- Thêm bảng trên trang Admin.
- Viết integration test có seed dữ liệu giả.

**Lab 3.2: Reverse ETL thứ hai: loyalty tier.**
- Từ `mart_customer_segments`, khách `champions` được nâng hạng `gold` nếu đang `bronze`/`silver`. Ghi **qua API** `PATCH /customers/{id}`, không ghi thẳng DB, để tôn trọng business logic và tạo CDC đúng.
- Giới hạn tốc độ 20 request/giây và retry khi gặp 5xx.
- Hỏi tiếp: thay đổi này sẽ quay lại `dim_customer` qua CDC thế nào? Có tạo vòng lặp phản hồi không?

**Lab 3.3: Semantic layer tối giản.** Viết file YAML định nghĩa metric (`revenue_usd`, `orders`, `aov`) và dimension (`date_day`, `channel`, `region`), cùng một hàm Python sinh SQL Trino từ yêu cầu `{"metrics": [...], "dimensions": [...], "filters": ...}`. So sánh với dbt Semantic Layer / MetricFlow.

## 6. Tự kiểm tra

1. Vì sao không cho trang Admin gọi thẳng Athena không có cache?
2. Reverse ETL khác một bảng view trong Postgres trỏ tới warehouse ở điểm nào?
3. Tại sao bỏ qua sync khi mart rỗng thay vì xoá sạch?
4. Ghi qua API khác ghi thẳng DB thế nào trong reverse ETL?
5. Chọn TTL cache dựa vào gì?

## 7. Hoàn thành khi

- [ ] Admin dashboard có cả số liệu real-time và theo ngày; gợi ý sản phẩm hiển thị trên storefront.
- [ ] Lab 3.1 có test; Lab 3.2 chạy được và có câu trả lời về vòng lặp phản hồi.

## Đọc thêm

- [Reverse ETL (Hightouch blog)](https://hightouch.com/blog/reverse-etl)
- [dbt Semantic Layer](https://docs.getdbt.com/docs/use-dbt-semantic-layer/dbt-sl)
