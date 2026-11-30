# Ngày 3: Query engine và data warehouse

**Kết quả cuối ngày:** bạn đọc được plan phân tán của Trino, giải thích được khi nào dùng Trino/Athena và khi nào cần Redshift, và tự chọn được dist/sort key có lý do.

## 1. Mục tiêu

- MPP và kiến trúc tách storage khỏi compute; columnar execution; vectorization.
- Trino: coordinator/worker, split, stage, connector, dynamic filtering, `EXPLAIN ANALYZE`.
- Athena: Trino serverless, tính tiền theo TB quét, workgroup có giới hạn quét.
- Redshift Serverless: RPU, distribution style (`AUTO`, `EVEN`, `KEY`, `ALL`), sort key, materialized view, Spectrum, WLM và usage limit.
- Mô hình chi phí và chọn engine theo workload.

## 2. Lý thuyết

### 2.1 Ba engine, một lakehouse

| | Trino (local) | Athena | Redshift Serverless |
|---|---|---|---|
| Lưu trữ | Iceberg trên S3 | Iceberg trên S3 | Bảng nội bộ (RMS) + Spectrum đọc S3 |
| Tính tiền | Hạ tầng tự quản | ~5 USD/TB quét | RPU-giờ khi chạy (tối thiểu 8 RPU) |
| Mạnh ở | Linh hoạt, federation (catalog `shop` đọc Postgres) | Ad-hoc, rẻ khi quét ít | BI concurrency cao, join phức tạp lặp lại, độ trễ ổn định |
| Yếu ở | Phải tự vận hành | Quét nhiều thì tốn; concurrency có quota | Đắt khi để chạy không; phải nạp dữ liệu |

Chiến lược của project: dữ liệu sống trong Iceberg; Athena cho ad-hoc và dbt; Redshift chỉ giữ vài bảng phục vụ BI được tối ưu bằng dist/sort key (`models/redshift`).

### 2.2 Giảm dữ liệu quét

1. **Partition pruning:** lọc theo cột partition (`ordered_at` tháng, `session_start` ngày).
2. **File skipping** bằng min/max (ngày 4 tuần 2, sort order).
3. **Projection:** chọn ít cột; không bao giờ `SELECT *` trên bảng fact.
4. **Pre-aggregation:** `agg_daily_sales` thay vì cộng `fct_order_items` mỗi lần tải trang.

### 2.3 Redshift: distribution và sort

- `DISTSTYLE KEY (customer_sk)` cho `rs_fct_order_items`: các dòng cùng khách nằm cùng slice, nên join với `rs_dim_customer` không cần phân phối lại.
- `DISTSTYLE ALL` cho dimension nhỏ: sao chép tới mọi node, join cục bộ.
- **Sort key** `(date_key, product_sk)`: zone map bỏ qua block khi lọc theo thời gian.
- **Materialized view** `rs_mv_revenue_by_region`: tính trước, refresh có kiểm soát.
- Usage limit 8 RPU-giờ/ngày, hành động `deactivate`: chặn chi phí bất ngờ.

### 2.4 Đọc plan của Trino

- `Fragment` tương ứng một stage. `RemoteSource` là ranh giới trao đổi dữ liệu. `ScanFilterProject` cho biết bao nhiêu dòng vào và ra.
- **Dynamic filtering:** join fact–dim thì Trino lấy giá trị khoá từ dim (nhỏ) để lọc fact ngay lúc scan.

## 3. Đọc code

| File | Câu hỏi định hướng |
|---|---|
| [models/redshift/](../dbt/ecom/models/redshift) | Vì sao `dist='all'` cho dim và `dist='customer_sk'` cho fact? |
| [infra/modules/warehouse/main.tf](../infra/modules/warehouse/main.tf) | Spectrum role được quyền gì? Vì sao `publicly_accessible = false` và bật `enhanced_vpc_routing`? |
| [infra/modules/query/main.tf](../infra/modules/query/main.tf) | `bytes_scanned_cutoff_per_query` để làm gì? |
| [week-2/docker/trino/catalog/shop.properties](../../week-2-lakehouse-streaming/docker/trino/catalog/shop.properties) | Federation: query nào đáng chạy xuyên Postgres và lakehouse, query nào không? |

## 4. Thực hành

```sql
-- docker exec -it ecom-dp-trino-1 trino --catalog lake
EXPLAIN ANALYZE
SELECT d.month, c.region, sum(f.line_amount_usd)
FROM marts.fct_order_items f
JOIN marts.dim_customer c ON f.customer_sk = c.customer_sk
JOIN marts.dim_date d ON f.date_key = d.date_key
WHERE f.ordered_at >= current_timestamp - INTERVAL '7' DAY
GROUP BY 1, 2;
```

Tìm `Input: … rows`, `Physical input`, và `dynamic filter` trong output.

So sánh hai query, chú ý `Physical input` (bytes đọc):

```sql
EXPLAIN ANALYZE SELECT sum(revenue_usd) FROM marts.agg_daily_sales;
EXPLAIN ANALYZE SELECT sum(line_amount_usd) FROM marts.fct_order_items WHERE is_revenue;
```

Federation: so tồn kho trong OLTP với số đã bán trong lakehouse:

```sql
SELECT p.product_id, i.quantity AS stock_now, sum(f.quantity) AS sold
FROM shop.public.inventory i
JOIN lake.silver.products p ON CAST(i.product_id AS varchar) = p.product_id
JOIN lake.marts.fct_order_items f ON f.product_sk IN (SELECT product_sk FROM lake.marts.dim_product WHERE product_id = p.product_id)
GROUP BY 1, 2 ORDER BY sold DESC LIMIT 5;
```

Redshift (không tốn tiền khi chỉ compile):

```bash
cd week-3-modeling-orchestration/dbt/ecom
DBT_PROFILES_DIR=. DBT_TARGET=redshift ../../../.venv/Scripts/python -m dbt.cli.main compile -s path:models/redshift
cat target/compiled/ecom/models/redshift/rs_fct_order_items.sql
```

## 5. Lab tự làm

**Lab 3.1: Bảng chi phí truy vấn.** Với 5 query phổ biến của admin dashboard và marketing, đo `Physical input` trên Trino rồi quy đổi sang chi phí Athena (~5 USD/TB) khi chạy 1.000 lần/ngày. Đề xuất bảng pre-aggregate nào cần thêm. Hiện thực một bảng (ví dụ `agg_daily_sales_by_channel`) và đo lại.

**Lab 3.2: Chọn key cho Redshift.** Thêm `rs_fct_sessions`. Viết lập luận chọn `dist` và `sort` dựa trên 3 query mẫu (theo ngày, theo channel, theo khách). So sánh `DISTSTYLE AUTO` với lựa chọn của bạn, và nêu khi nào nên tin AUTO.

**Lab 3.3: Giới hạn chi phí.** Hạ `bytes_scanned_cutoff_per_query` của workgroup xuống 100 MB trong module `query` và chạy `make tf-plan WEEK=3`. Nếu đã apply, viết một query cố tình quét lớn để thấy Athena huỷ query.

## 6. Tự kiểm tra

1. Vì sao "tách storage khỏi compute" quan trọng với chi phí?
2. Athena tính tiền theo gì? Ba cách giảm chi phí đó?
3. `DISTSTYLE ALL` hợp với bảng nào, và vì sao không hợp với fact?
4. Dynamic filtering làm gì?
5. Khi nào federation query là ý tưởng tồi?

## 7. Hoàn thành khi

- [ ] Đọc được `EXPLAIN ANALYZE` và chỉ ra các con số quan trọng.
- [ ] Lab 3.1 có bảng chi phí và một bảng pre-aggregate mới.
- [ ] Lab 3.2 có lập luận dist/sort bằng văn bản.

## Đọc thêm

- [Trino: EXPLAIN ANALYZE](https://trino.io/docs/current/sql/explain-analyze.html)
- [Athena: Performance tuning](https://docs.aws.amazon.com/athena/latest/ug/performance-tuning.html)
- [Redshift: Distribution styles](https://docs.aws.amazon.com/redshift/latest/dg/c_choosing_dist_sort.html)
