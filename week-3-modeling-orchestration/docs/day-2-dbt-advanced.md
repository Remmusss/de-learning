# Ngày 2: dbt nâng cao

**Kết quả cuối ngày:** bạn giải thích được mọi config trong project, chuyển được một model sang incremental mà không sai số liệu, và viết được unit test cho logic phức tạp.

## 1. Mục tiêu

- Materialization: view, table, incremental (strategy `merge` / `append` / `delete+insert`), ephemeral, materialized view.
- Incremental đúng cách: `unique_key`, `is_incremental()`, cửa sổ lookback, `on_schema_change`, `--full-refresh`.
- Snapshot (strategy `timestamp` / `check`, `hard_deletes`).
- Macro và cross-database: `generate_schema_name`, `lake_schema`, macro tiện ích, Jinja.
- Test:
  - generic: `unique`, `not_null`, `accepted_values`, `relationships`
  - package: `dbt_utils`
  - singular test và generic test tự viết (`recency_within`)
  - **unit test**, **model contract**
- Source freshness, exposure, `dbt build` theo DAG, selector, `state:modified`.
- Một project chạy trên nhiều target: `local` (Trino), `athena`, `redshift`.

## 2. Lý thuyết

### 2.1 Incremental model

```sql
{% if is_incremental() %}
where updated_at > (select coalesce(max(updated_at), <beginning>) from {{ this }})
{% endif %}
```

- Có `unique_key` và `merge` nghĩa là update dòng đã có. Không có `unique_key` thì chỉ append, và dễ tạo trùng.
- **Lookback** (`fct_sessions`): một phiên kéo dài qua hai lần chạy. Ta tính lại mọi phiên có event mới trong 3 giờ gần nhất (`var("session_lookback_hours")`), sau đó merge theo `session_id`.
- Khi logic đổi, dữ liệu cũ không tự sửa. Chạy `dbt build --full-refresh -s model` để dựng lại toàn bộ.

### 2.2 Contract và unit test

- **Contract** (`agg_daily_sales`): khoá tên cột và kiểu dữ liệu. Ai đổi kiểu `revenue_usd` thì build lỗi ngay, thay vì làm vỡ dashboard và reverse ETL ở phía sau.
- **Unit test** (`rfm_quintiles_map_to_segments`): kiểm logic với dữ liệu giả, không cần dữ liệu thật.
  - Bài học có thật từ lúc viết project: phiên bản đầu của test chỉ có 1 khách, nên `ntile(5)` xếp mọi người vào bucket 1 và kết quả ra `hibernating`.
  - Unit test tốt phải có **đủ dữ liệu để thể hiện hành vi**: 5 khách với giá trị RFM tách biệt.

### 2.3 Test ở đâu, mức độ nào

| Mức | Ví dụ | Severity |
|---|---|---|
| Source | `freshness` | warn ở 6 giờ, error ở 24 giờ |
| Staging | `unique`/`not_null` khoá, `accepted_values` trạng thái | error |
| Marts | `relationships` fact → dim, `mutually_exclusive_ranges` cho SCD2, `expression_is_true` | error hoặc warn |
| Logic | unit test | error |

`severity: warn` cho các vấn đề chấp nhận được tạm thời. Ví dụ `product_sk` null khi snapshot chưa kịp chạy: pipeline không dừng, nhưng phải có người xem.

### 2.4 Một code base, nhiều engine

- `generate_schema_name`: local tạo `staging`/`marts`; Athena tạo `ecom_dp_staging`/`ecom_dp_marts`.
- `+table_type: iceberg` cho Athena để `merge` hoạt động.
- Model trong `models/redshift` chỉ bật khi `target.type == 'redshift'` và đọc marts qua external schema (Spectrum).
- Hàm SQL: Trino và Athena (engine v3) gần như giống nhau, còn Redshift khác (không có `sequence`, `count_if`, `min_by`). Đó là lý do Redshift chỉ dùng cho tầng phục vụ cuối.

## 3. Đọc code

| File | Câu hỏi định hướng |
|---|---|
| [dbt_project.yml](../dbt/ecom/dbt_project.yml) | Config nào áp dụng theo thư mục? `flags` để làm gì? |
| [macros/schemas.sql](../dbt/ecom/macros/schemas.sql), [macros/helpers.sql](../dbt/ecom/macros/helpers.sql) | `table_properties` trả gì cho Trino và gì cho các engine khác? |
| [marts/core/fct_sessions.sql](../dbt/ecom/models/marts/core/fct_sessions.sql) | Lookback hoạt động thế nào? |
| [snapshots/snap_products.yml](../dbt/ecom/snapshots/snap_products.yml) | `strategy: check` so sánh những cột nào? |
| [marts/_marts.yml](../dbt/ecom/models/marts/_marts.yml) | Unit test khai báo input bằng SQL như thế nào? Exposure dùng để làm gì? |

## 4. Thực hành

Các lệnh dưới đây chạy trong `week-3-modeling-orchestration/dbt/ecom`, sau khi đặt `export DBT_PROFILES_DIR=.`:

```bash
DBT="../../../.venv/Scripts/python -m dbt.cli.main"
$DBT build -s +fct_sessions
$DBT build -s fct_sessions
$DBT test -s test_type:unit
$DBT source freshness
$DBT ls -s marts --resource-type model --output name
$DBT compile -s fct_order_items && cat target/compiled/ecom/models/marts/core/fct_order_items.sql
$DBT run -s fct_order_items --debug | grep -i "merge into"
DBT_TARGET=athena $DBT compile -s int_fx_daily
```

Lệnh `build -s fct_sessions` lần thứ hai chạy nhánh incremental. Mở `target/run/.../fct_sessions.sql` để xem câu `MERGE` mà dbt sinh ra.

Thử phá contract: sửa `agg_daily_sales.sql` để `orders` trả `integer`, rồi chạy `$DBT build -s agg_daily_sales`. Mong đợi lỗi contract. Hoàn tác sau khi xem.

## 5. Lab tự làm

**Lab 2.1: Incremental cho `fct_order_lifecycle`.**
- Chuyển model sang incremental `merge` theo `order_id`. Chỉ tính lại những đơn có thay đổi trạng thái mới (`source_ts` lớn hơn max hiện có trừ 1 giờ).
- Chứng minh kết quả trùng khớp với bản `--full-refresh`. Viết một singular test `tests/lifecycle_matches_full.sql` hoặc so sánh bằng `EXCEPT`.

**Lab 2.2: Generic test tự viết.** Viết `test row_count_close_to(model, compare_model, tolerance_pct)` để so số dòng giữa hai model. Áp dụng: `fct_orders` so với `stg_orders` lệch không quá 0%, `fct_sessions` so với số phiên phân biệt trong `stg_clickstream`.

**Lab 2.3: Unit test cho `int_customer_versions`.** Đầu vào là 4 thay đổi của cùng khách: tạo; đổi tên (không theo dõi); đổi quốc gia; đổi quốc gia lại như cũ.
- Mong đợi: 3 phiên bản.
- `valid_from` của phiên bản đầu là 1900-01-01.
- Chỉ phiên bản cuối có `is_current`.

## 6. Tự kiểm tra

1. Incremental không có `unique_key` thì rủi ro gì?
2. Khi nào phải `--full-refresh`? Với bảng 10 tỷ dòng thì làm gì thay thế?
3. Contract khác test ở điểm nào?
4. Unit test của dbt chạy ở đâu và có tốn chi phí warehouse không?
5. Vì sao `table_type` phải là `iceberg` trên Athena để dùng được `merge`?

## 7. Hoàn thành khi

- [ ] Đã đọc được câu MERGE do dbt sinh; đã thấy contract báo lỗi.
- [ ] Lab 2.1 có bằng chứng incremental khớp full refresh; Lab 2.3 pass.

## Đọc thêm

- [dbt: Incremental models](https://docs.getdbt.com/docs/build/incremental-models)
- [dbt: Unit tests](https://docs.getdbt.com/docs/build/unit-tests)
- [dbt: Model contracts](https://docs.getdbt.com/docs/collaborate/govern/model-contracts)
- [dbt-trino](https://docs.getdbt.com/docs/core/connect-data-platform/trino-setup), [dbt-athena](https://docs.getdbt.com/docs/core/connect-data-platform/athena-setup)
