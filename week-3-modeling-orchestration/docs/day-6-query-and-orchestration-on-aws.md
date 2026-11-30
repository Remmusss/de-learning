# Ngày 6: Query và orchestration trên AWS

**Kết quả cuối ngày:** stack tuần 3 validate và plan được. dbt compile được cho Athena và Redshift. Bạn hiểu chi phí cũng như cách bật/tắt Redshift và MWAA theo ngày học.

## 1. Mục tiêu

- Athena workgroup: enforce config, kết quả mã hoá, giới hạn bytes quét, engine v3.
- dbt-athena với bảng Iceberg; khác biệt dialect cần lưu ý.
- Redshift Serverless: namespace và workgroup, mật khẩu admin do AWS quản lý, IAM role cho Spectrum, usage limit, đặt trong VPC.
- MWAA: environment class, DAG trên S3, requirements, startup script, mạng private có NAT, execution role.
- Gắn quyền Athena vào task role của shop-api (`/analytics/daily-sales` trên AWS).

## 2. Lý thuyết

### 2.1 Bản đồ local và AWS của tuần 3

| Local | AWS |
|---|---|
| Trino + `dbt-trino` (target `local`) | Athena + `dbt-athena` (target `athena`) |
| — | Redshift Serverless + `dbt-redshift` (target `redshift`, chỉ `models/redshift`) |
| Airflow 3 trong Docker | MWAA (bật bằng `enable_mwaa`) |
| `spark_job` → Spark Connect | `spark_job` → `EmrServerlessStartJobOperator` (deferrable) |

### 2.2 Những khác biệt dialect cần biết

- Athena với Iceberg: bảng do dbt tạo cần `table_type='iceberg'` (đã đặt trong `dbt_project.yml`).
- Kiểu `timestamp(6) with time zone` được hỗ trợ khi **đọc** bảng Iceberg do Spark tạo. Khi Athena tạo bảng Iceberg bằng CTAS, nó có thể yêu cầu `timestamp(6)` không có time zone. Nếu gặp lỗi này ở Lab 6.1, cast trong macro `beginning_of_time`/`end_of_time` theo `target.type`.
- Redshift không có `sequence`, `count_if`, `min_by`, `max_by`. Vì vậy Redshift chỉ đọc marts đã dựng sẵn qua Spectrum và tối ưu cho BI.

### 2.3 MWAA

- Bắt buộc chạy trong 2 private subnet, và worker cần ra internet (PyPI, API tỷ giá). Bật `enable_nat = true` ở stack tuần 1 trước khi `enable_mwaa = true` ở tuần 3.
- Code được deploy lên S3:
  - `airflow/dags/` gồm DAG tuần 3 cộng package `pipelines` cộng dbt project
  - DAG tuần 4 và package `activation` do stack tuần 4 upload
- Startup script export biến `ECOM_*` và cài dbt vào virtualenv riêng.
- Chi phí: `mw1.micro` khoảng 0.26 USD/giờ, NAT khoảng 0.06 USD/giờ cộng phí theo GB. Tắt ngay sau buổi học.

### 2.4 Quyền theo tính năng

- Stack tuần 3 thêm policy `week3-query-marts` vào task role của shop-api: Athena trên workgroup `ecom-dp`, Glue read, S3 lakehouse read, ghi kết quả Athena.
- Tuần 1 không có quyền này. Đó là ví dụ về việc quyền **đi theo tính năng**.

## 3. Đọc code

| File | Câu hỏi định hướng |
|---|---|
| [infra/stack/remote_state.tf](../infra/stack/remote_state.tf) | Tuần 3 dùng output của cả tuần 1 và tuần 2. Đó là những output nào? |
| [modules/query/main.tf](../infra/modules/query/main.tf) | Vì sao `enforce_workgroup_configuration = true`? |
| [modules/warehouse/main.tf](../infra/modules/warehouse/main.tf) | `manage_admin_password` khác `random_password` ở điểm nào? |
| [modules/orchestration/main.tf](../infra/modules/orchestration/main.tf) | Startup script cài gì? Role của MWAA được `iam:PassRole` cho role nào, với điều kiện gì? |
| [dbt/ecom/profiles.yml](../dbt/ecom/profiles.yml) | Ba target lấy thông tin kết nối từ biến môi trường nào? |

## 4. Thực hành

```bash
make tf-validate WEEK=3
cd week-3-modeling-orchestration/dbt/ecom
for t in athena redshift; do DBT_PROFILES_DIR=. DBT_TARGET=$t ../../../.venv/Scripts/python -m dbt.cli.main compile; done
grep -n "ecom_dp_silver" target/compiled/ecom/models/staging/stg_orders.sql
```

Lưu ý: với `DBT_TARGET=athena`, `target/` sẽ chứa SQL của Athena. Chạy lại `compile` với target local trước khi build ở local.

Nếu đã apply tuần 1 và 2:

```bash
make tf-init WEEK=3 STATE_BUCKET=ecom-dp-tfstate-<account_id>
make tf-plan WEEK=3 TF_VAR_state_bucket=ecom-dp-tfstate-<account_id>
```

Bật Redshift cho một buổi học: đặt `enable_redshift = true` trong `dev.tfvars`, chạy plan và apply, rồi tạo external schema:

```sql
CREATE EXTERNAL SCHEMA lake_marts FROM DATA CATALOG DATABASE 'ecom_dp_marts' IAM_ROLE default;
```

Sau đó chạy `dbt build --target redshift`. Xong thì đặt lại `enable_redshift = false` và apply.

## 5. Lab tự làm

**Lab 6.1: dbt trên Athena** (cần đã apply tuần 1–3 và đã có silver trên AWS).
- Chạy `DBT_TARGET=athena dbt build`.
- Ghi lại mọi lỗi dialect, sửa bằng macro rẽ nhánh theo `target.type`. Không viết SQL riêng cho từng engine.
- Mục tiêu: `dbt build` xanh trên cả `local` và `athena`.
- Nếu không apply, thực hiện bản rút gọn: đọc SQL đã compile cho Athena và dự đoán dòng nào có thể lỗi, rồi kiểm chứng bằng tài liệu Athena.

**Lab 6.2: Chi phí MWAA và lựa chọn khác.** So sánh chi phí một tháng chạy 8 giờ/ngày của ba phương án:
- (a) MWAA `mw1.micro` cộng NAT.
- (b) Step Functions cộng EventBridge gọi EMR Serverless và Athena.
- (c) Airflow tự host trên ECS.

Viết lại `lakehouse_batch` dưới dạng state machine definition (JSON/ASL). Chỉ cần thiết kế, chưa cần hiện thực.

**Lab 6.3: Least privilege cho MWAA.** Rà policy `mwaa` và tìm statement có `resources = ["*"]`. Thu hẹp những gì có thể thu hẹp (ví dụ Glue theo ARN database của project), rồi chạy `make tf-validate WEEK=3`.

## 6. Tự kiểm tra

1. Vì sao MWAA cần NAT, còn EMR Serverless thì không?
2. `iam:PassRole` kèm điều kiện `iam:PassedToService` chống được gì?
3. Usage limit của Redshift có `breach_action = deactivate` thì điều gì xảy ra với dashboard?
4. Vì sao dữ liệu "sống" trong Iceberg chứ không phải trong Redshift?
5. Khi nào Step Functions tốt hơn Airflow?

## 7. Hoàn thành khi

- [ ] `make tf-validate WEEK=3` thành công; dbt compile được cho cả 3 target.
- [ ] Lab 6.2 có bảng chi phí và bản thiết kế state machine.
- [ ] **Tổng kết tuần 3:** đạt các mục trong [README tuần](../README.md).

## Đọc thêm

- [dbt-athena: Iceberg tables](https://docs.getdbt.com/reference/resource-configs/athena-configs)
- [Amazon MWAA: Networking](https://docs.aws.amazon.com/mwaa/latest/userguide/networking-about.html)
- [Redshift Serverless: Usage limits](https://docs.aws.amazon.com/redshift/latest/mgmt/serverless-workgroup-max-rpu.html)
