# Ngày 1: Governance, bảo mật dữ liệu và lineage

**Kết quả cuối ngày:** bạn phân loại được dữ liệu của project theo mức nhạy cảm, chặn được analyst đọc PII ở cả local (Trino) và AWS (Lake Formation), và lần theo được lineage của một bảng mart tới tận nguồn.

## 1. Mục tiêu

- Phân loại dữ liệu (public, internal, restricted) và PII.
- Kỹ thuật bảo vệ PII: tối thiểu hoá, hash hoặc pseudonymize, mask, tokenize; quyền xoá dữ liệu (GDPR right to be forgotten) trên lakehouse.
- Kiểm soát truy cập: RBAC, ABAC/tag-based (Lake Formation LF-tags), column-level và row-level.
- Mã hoá, bí mật, và audit (CloudTrail, S3 access log).
- Lineage theo chuẩn OpenLineage; Marquez; lineage cấp cột.
- Data catalog: dbt docs, Glue Data Catalog, metadata (`meta: contains_pii`).

## 2. Lý thuyết

### 2.1 Phân loại dữ liệu trong project

| Mức | Tầng / bảng | Ai được đọc |
|---|---|---|
| restricted | `bronze.*`, `silver.customers` (email, phone, name), `silver.addresses` | Data engineer, job pipeline |
| internal | `staging.*`, `intermediate.*` | Data team |
| public (trong công ty) | `marts.*` (email chỉ còn `email_sha256`), `reference.*` | Analyst, BI, reverse ETL |

Nguyên tắc: **PII không đi qua tầng silver**. Marts dùng hash để vẫn join hoặc đếm phân biệt được mà không lộ giá trị thật. Khoá khách hàng là UUID, vốn đã là pseudonym.

### 2.2 Xoá dữ liệu cá nhân trên lakehouse

Khi khách yêu cầu xoá:
1. Xoá trong OLTP. CDC phát `op = d` và silver đánh dấu `_is_deleted`.
2. Bronze vẫn còn `row_json` cũ. Phải chạy `DELETE FROM bronze.cdc_events WHERE …`, rồi `expire_snapshots` và `rewrite_data_files` để dữ liệu thực sự biến mất khỏi các file cũ.
3. Ghi nhận việc xoá vào audit log.

Đây là lý do retention của snapshot là quyết định có tính pháp lý, không chỉ là chuyện kỹ thuật.

### 2.3 Lake Formation và LF-tags

- Thay vì cấp quyền theo từng bảng, gắn tag `sensitivity=public|internal|restricted` cho **database**; bảng thừa kế tag. Role analyst được `SELECT` trên mọi bảng có `sensitivity=public`, nên bảng mart mới tự động được cấp quyền.
- **Hybrid access mode:** các role IAM sẵn có (EMR, Firehose) vẫn hoạt động, trong khi analyst bị kiểm soát bằng Lake Formation. Cho phép chuyển đổi dần dần.
- ⚠️ `aws_lakeformation_data_lake_settings` ghi đè danh sách admin **của toàn bộ tài khoản**. Vì vậy module mặc định tắt (`enable_lakeformation = false`); chỉ bật trên tài khoản dành riêng cho project.

### 2.4 Lineage

- OpenLineage chuẩn hoá các sự kiện `START`/`COMPLETE` của job, kèm input/output dataset và facet (schema, lineage cột).
- Spark gửi qua `OpenLineageSparkListener` (được bật khi có `OPENLINEAGE_URL`; compose tuần 4 đặt `http://marquez:5000`). Airflow gửi qua provider `openlineage`. dbt có thể gửi qua `dbt-ol`.
- Lineage trả lời được hai câu hỏi:
  - "Nếu đổi cột X ở silver thì những dashboard nào bị ảnh hưởng?" (impact analysis)
  - "Số liệu này sai, nó đến từ đâu?" (root cause)

## 3. Đọc code

| File | Câu hỏi định hướng |
|---|---|
| [infra/modules/governance/main.tf](../infra/modules/governance/main.tf) | Role analyst được quyền gì qua IAM và gì qua Lake Formation? Vì sao assume role đòi MFA? |
| [week-3 marts/core/dim_customer.sql](../../week-3-modeling-orchestration/dbt/ecom/models/marts/core/dim_customer.sql) | Hash email ở đâu? Có cần thêm salt không? |
| [week-2 docker/spark/entrypoint.sh](../../week-2-lakehouse-streaming/docker/spark/entrypoint.sh) | Listener OpenLineage được bật có điều kiện như thế nào? |
| [docker/compose.yml](../docker/compose.yml) | Tuần 4 đã ghi đè những biến môi trường nào của Spark và Airflow? |

## 4. Thực hành

```bash
make up WEEK=4
make bronze silver
```

Mở Marquez UI ở http://localhost:3001, chọn namespace `ecom-dp`. Tìm dataset `silver.orders` và xem job nào ghi, job nào đọc. Kiểm tra qua API:

```bash
curl -s "localhost:5000/api/v1/namespaces/ecom-dp/jobs" | python -m json.tool | grep '"name"' | head
curl -s "localhost:5000/api/v1/search?q=orders" | python -m json.tool | head -40
```

Kiểm tra PII không lọt vào marts:

```sql
-- Trino
SELECT column_name FROM lake.information_schema.columns
WHERE table_schema = 'marts' AND regexp_like(column_name, 'email|phone|name|line1');
```

Kết quả chỉ nên có `email_sha256` và các tên sản phẩm/danh mục (không phải PII).

## 5. Lab tự làm

**Lab 1.1: Phân quyền trong Trino** (file-based access control).
1. Tạo `week-4-governance-operations/docker/trino/rules.json` với 2 user:
   - `engineer`: đọc mọi thứ.
   - `analyst`: chỉ đọc schema `marts` và `reference`; với `silver.customers` thì không được đọc các cột `email`, `phone`, `full_name`.
2. Mount file vào Trino trong compose tuần 4 (`/etc/trino/rules.json`) và cấu hình `access-control.properties` với `access-control.name=file`, `security.config-file=/etc/trino/rules.json`.
3. Kiểm tra:
   - `trino --user analyst --execute "SELECT email FROM lake.silver.customers"` phải bị từ chối.
   - `SELECT * FROM lake.marts.dim_customer` chạy được.

**Lab 1.2: Quy trình xoá dữ liệu cá nhân.** Viết job `pipelines`-style `erase_customer --customer-id …`:
- Xoá dòng trong `bronze.cdc_events` có `row_json` chứa `customer_id`, và trong `silver.customers` / `silver.addresses`.
- Chạy `rewrite_data_files` và `expire_snapshots(older_than => now())` cho các bảng đó.
- Ghi một dòng vào `bronze.erasure_log`.
- Chứng minh bằng time travel rằng snapshot cũ không còn đọc được.

**Lab 1.3: Lineage cho dbt.**
- Cài `openlineage-dbt` trong venv, chạy `dbt-ol build` với `OPENLINEAGE_URL=http://localhost:5000` và namespace `ecom-dp`.
- Trên Marquez, lần lineage từ `marts.agg_daily_sales` về `silver.orders` rồi về job `cdc_to_bronze`.

## 6. Tự kiểm tra

1. Vì sao hash email mà không xoá hẳn cột? Hash không salt có rủi ro gì?
2. Tag-based access control hơn grant theo bảng ở điểm nào?
3. Xoá dữ liệu cá nhân trên Iceberg cần những bước nào để thực sự xoá khỏi đĩa?
4. Lineage cấp bảng khác lineage cấp cột thế nào? Khi nào cần cấp cột?
5. Vì sao Lake Formation trong project mặc định tắt?

## 7. Hoàn thành khi

- [ ] Thấy lineage của `silver.orders` trên Marquez.
- [ ] Lab 1.1: analyst bị chặn đọc PII, đọc được marts.
- [ ] Lab 1.2: chứng minh dữ liệu đã xoá không còn qua time travel.

## Đọc thêm

- [OpenLineage](https://openlineage.io/docs/), [Marquez](https://marquezproject.ai/)
- [Lake Formation tag-based access control](https://docs.aws.amazon.com/lake-formation/latest/dg/tag-based-access-control.html)
- [Trino file-based access control](https://trino.io/docs/current/security/file-system-access-control.html)
