# Ngày 1: Dimensional modeling theo Kimball

**Kết quả cuối ngày:** bạn vẽ được bus matrix của shop, xác định grain cho từng fact, giải thích vì sao `dim_customer` cần SCD2, và thêm được một fact mới theo đúng quy trình.

## 1. Mục tiêu

- Quy trình 4 bước của Kimball: chọn business process, khai báo grain, xác định dimension, xác định fact.
- Ba loại fact: transaction, periodic snapshot, accumulating snapshot. Thêm factless fact.
- Dimension: conformed dimension, surrogate key, SCD loại 0/1/2/3/6, role-playing dimension.
- So sánh nhanh với Data Vault 2.0 và One Big Table (OBT).
- Cấu trúc dbt project: staging → intermediate → marts.

## 2. Lý thuyết

### 2.1 Grain là quyết định quan trọng nhất

"Một dòng trong bảng này là gì?" Hãy trả lời bằng một câu trước khi viết SQL.

| Fact | Grain | Loại |
|---|---|---|
| `fct_order_items` | một dòng sản phẩm trong một đơn | Transaction |
| `fct_orders` | một đơn hàng | Transaction (tổng hợp) |
| `fct_sessions` | một phiên duyệt web | Transaction (dựng từ event) |
| `fct_order_lifecycle` | một đơn hàng, cập nhật khi đạt từng mốc trạng thái | **Accumulating snapshot** |
| `agg_daily_sales` | một ngày | Periodic snapshot / aggregate |

Trộn grain (ví dụ cột "tổng đơn" lặp lại trên mỗi dòng item) dẫn tới lỗi cộng đôi, loại lỗi phổ biến nhất trong BI.

### 2.2 Fact: additive, semi-additive, non-additive

- `line_amount_usd`: cộng được theo mọi chiều (additive).
- Tồn kho: cộng theo sản phẩm được, nhưng không cộng theo thời gian (semi-additive).
- `conversion_rate`: không cộng được, phải tính lại từ tử số và mẫu số (non-additive).

### 2.3 SCD (Slowly Changing Dimension)

| Loại | Hành vi | Trong project |
|---|---|---|
| 0 | Không bao giờ đổi | `signed_up_at` |
| 1 | Ghi đè, không giữ lịch sử | `email` (đã hash) |
| 2 | Thêm dòng mới với `valid_from` / `valid_to` | `country_code`, `loyalty_tier`, `currency` của `dim_customer`; `price` của `dim_product` |
| 3 | Thêm cột "giá trị trước đó" | — |
| 6 | Kết hợp 1 + 2 + 3 | Lab |

**Vì sao SCD2 quan trọng:** một khách ở Singapore mua hàng, tháng sau chuyển sang Đức. Doanh thu tháng trước phải tính cho Singapore. Join fact với dimension theo **thời điểm giao dịch** (`ordered_at` nằm trong khoảng `[valid_from, valid_to)`) thay vì phiên bản hiện tại.

### 2.4 SCD2 từ CDC log và dbt snapshot

- `dbt snapshot` chỉ chụp trạng thái **tại lúc chạy**. Thay đổi xảy ra rồi bị đổi lại giữa hai lần chạy sẽ biến mất.
- `int_customer_versions` dựng SCD2 từ `bronze.cdc_events`, nơi có **mọi** thay đổi kèm `source_ts`. Kết quả chính xác hơn và có thể dựng lại lịch sử bất cứ lúc nào.
- Dòng đầu tiên của mỗi khách có `valid_from = 1900-01-01`, để các đơn hàng phát sinh trước khi CDC chạy vẫn join được.
- Chỉ tạo phiên bản mới khi **thuộc tính được theo dõi** thay đổi: so `attributes_hash` với `lag(...)`.

### 2.5 Conformed dimension và bus matrix

| Business process ↓ / Dimension → | date | customer | product | channel | currency |
|---|---|---|---|---|---|
| Orders | ✓ | ✓ | ✓ | | ✓ |
| Sessions | ✓ | ✓ | | ✓ | |
| Payments (Lab) | ✓ | ✓ | | | ✓ |

Dimension dùng chung giữa các process (`dim_date`, `dim_customer`) là **conformed**: cùng key, cùng ý nghĩa. Nhờ vậy có thể "drill across" từ phiên duyệt web sang đơn hàng.

### 2.6 So với Data Vault và OBT

- **Data Vault** (hub, link, satellite): tối ưu cho tích hợp nhiều nguồn và audit, nhưng truy vấn phức tạp. Thường đặt *trước* tầng Kimball.
- **OBT:** một bảng rất rộng, rất nhanh với engine dạng cột. Phù hợp cho một use case cụ thể, nhưng khó tái sử dụng và trùng lặp logic.

### 2.7 Các tầng của dbt

- **staging** (`stg_*`): một model cho mỗi nguồn; đổi tên, ép kiểu, lọc bản ghi bị xoá. Materialize dạng view.
- **intermediate** (`int_*`): logic tái sử dụng như enrich, forward-fill tỷ giá, dựng phiên bản SCD.
- **marts** (`dim_*`, `fct_*`, `mart_*`, `agg_*`): mô hình dành cho người dùng cuối, có test và contract.

## 3. Đọc code

| File | Câu hỏi định hướng |
|---|---|
| [models/staging/_sources.yml](../dbt/ecom/models/staging/_sources.yml) | Schema của source thay đổi theo target thế nào? |
| [intermediate/int_customer_versions.sql](../dbt/ecom/models/intermediate/int_customer_versions.sql) | Thay đổi `full_name` có sinh phiên bản mới không? Vì sao? |
| [intermediate/int_fx_daily.sql](../dbt/ecom/models/intermediate/int_fx_daily.sql) | Cuối tuần không có tỷ giá thì lấy tỷ giá nào? |
| [marts/core/fct_order_items.sql](../dbt/ecom/models/marts/core/fct_order_items.sql) | Join dimension theo thời điểm như thế nào? |
| [marts/core/fct_order_lifecycle.sql](../dbt/ecom/models/marts/core/fct_order_lifecycle.sql) | Các mốc thời gian lấy từ đâu? Vì sao không lấy được từ silver? |

## 4. Thực hành

```bash
make up WEEK=3
make dbt-build
cd week-3-modeling-orchestration/dbt/ecom
DBT_PROFILES_DIR=. ../../../.venv/Scripts/python -m dbt.cli.main docs generate
DBT_PROFILES_DIR=. ../../../.venv/Scripts/python -m dbt.cli.main docs serve --port 8085
```

Mở http://localhost:8085 và xem lineage graph từ `source.silver.orders` tới `agg_daily_sales`.

Kiểm chứng SCD2. Đổi quốc gia của một khách có đơn hàng, đặt thêm một đơn, rồi chạy lại pipeline:

```bash
CID=$(docker exec ecom-dp-postgres-1 psql -U shop -d shop -tAc "select customer_id from orders limit 1")
curl -s -X PATCH localhost:8000/customers/$CID -H 'Content-Type: application/json' -d '{"country_code":"DE"}'
make bronze silver dbt-build
```

```sql
-- Trino
SELECT customer_id, country_code, currency, valid_from, valid_to, is_current
FROM marts.dim_customer WHERE customer_id = '<CID>' ORDER BY valid_from;
SELECT o.order_id, o.ordered_at, c.country_code
FROM marts.fct_orders o JOIN marts.dim_customer c ON o.customer_sk = c.customer_sk
WHERE o.customer_id = '<CID>';
```

Mong đợi: 2 phiên bản. Đơn cũ trỏ về phiên bản cũ (ví dụ `SG`), còn đơn mới trỏ về `DE`.

## 5. Lab tự làm

**Lab 1.1: Bus matrix và tài liệu grain.** Viết `dbt/ecom/models/marts/_bus_matrix.md` dưới dạng dbt docs block (`{% docs bus_matrix %}`), gắn vào description của model, và ghi rõ grain của mỗi fact. Kiểm tra trên `dbt docs`.

**Lab 1.2: `fct_payments`.**
- Grain: một payment attempt.
- Cột: `payment_sk`, `order_id`, `customer_sk` (theo thời điểm), `date_key`, `method`, `status`, `amount`, `amount_usd`, `is_refund`.
- Có test `unique` và `relationships` tới `dim_customer`.
- Trả lời: payment thất bại có nên nằm trong fact không? (Gợi ý: factless và tỷ lệ thất bại.)

**Lab 1.3: SCD loại 6 cho `dim_customer`.** Thêm cột `current_loyalty_tier` vào mọi phiên bản (loại 1 trên nền loại 2) để báo cáo "doanh thu lịch sử theo hạng **hiện tại** của khách". Viết test chứng minh mọi phiên bản của cùng một khách có cùng `current_loyalty_tier`.

## 6. Tự kiểm tra

1. Grain của `fct_order_items` là gì? Vì sao không đặt `total_amount` của đơn vào bảng này?
2. Accumulating snapshot khác transaction fact ở điểm nào?
3. Vì sao surrogate key của `dim_customer` gồm cả `valid_from`?
4. dbt snapshot bỏ sót những thay đổi nào?
5. Khi nào chọn OBT thay vì star schema?

## 7. Hoàn thành khi

- [ ] `make dbt-build` xanh; đã xem lineage trên dbt docs.
- [ ] Đã chứng minh SCD2 với hai đơn hàng ở hai quốc gia.
- [ ] Lab 1.2 có model và test pass.

## Đọc thêm

- Kimball & Ross, *The Data Warehouse Toolkit* (3rd ed.), chương 1–5.
- [dbt: How we structure our dbt projects](https://docs.getdbt.com/best-practices/how-we-structure/1-guide-overview)
- [Kimball techniques: SCD](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/)
