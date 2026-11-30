# Ngày 4: Chiến lược test và CI cho data platform

**Kết quả cuối ngày:** bạn có bản đồ test cho từng loại code (Python, SQL, IaC, contract), chạy được CI trên máy bằng `act`, và tự viết integration test đi xuyên qua Kafka.

## 1. Mục tiêu

- Kim tự tháp test trong data engineering: unit (hàm thuần), component (Spark/dbt với dữ liệu nhỏ), integration (stack thật bằng compose), contract, data test, end-to-end.
- Viết code dễ test: tách logic thuần khỏi I/O (`build_query`, `merge_sql`, `to_rows`, `zipf_weights`).
- Test hạ tầng: `terraform fmt/validate`, tflint, checkov; plan như một bài test.
- GitHub Actions: job, matrix, cache, concurrency, service container và compose, artifact, job summary.

## 2. Lý thuyết

### 2.1 Test nào cho code nào

| Loại code | Test | Ví dụ trong repo |
|---|---|---|
| Logic Python thuần | Unit (pytest) | `test_pure.py`, `test_behavior.py`, `test_unit.py` |
| Lambda | Unit với mock boto3 | `test_lambda_handler.py` |
| Reverse ETL | Unit với mock DB và warehouse | `test_segments.py` |
| API và giao dịch | Integration với Postgres thật | `test_integration.py` (marker `integration`) |
| Contract của event | Registry compatibility + Pydantic | `register-schemas`, test `ClickEvent` |
| SQL của dbt | Unit test, data test, contract | `_marts.yml` |
| Pipeline Spark | Chạy trên dữ liệu nhỏ, đối soát | Lab hôm nay |
| Terraform | validate, tflint, checkov, plan | job `terraform`, `lint-iac` |

### 2.2 Data test và code test

- **Code test:** kiểm logic với dữ liệu giả, chạy trước khi merge.
- **Data test:** kiểm dữ liệu thật mỗi lần pipeline chạy (WAP, dbt test).

Cần cả hai. Code đúng vẫn có thể gặp dữ liệu sai.

### 2.3 Thiết kế CI của repo

```
pull_request ─▶ python (ruff, pytest) ─▶ integration (compose tuần 1 + pytest -m integration)
            ├─▶ dbt (parse local/athena/redshift)
            ├─▶ web (tsc + vite build)
            ├─▶ terraform (matrix: 5 stack, fmt + validate)
            ├─▶ lint-iac (tflint, checkov soft-fail)
            └─▶ plan (matrix tuần 1→4, OIDC, chỉ khi có vars.AWS_PLAN_ROLE_ARN)
```

- `concurrency` huỷ run cũ khi có commit mới trên cùng nhánh.
- `cache: pip` / `cache: npm` giúp CI chạy nhanh hơn.
- Plan được ghi vào job summary để reviewer đọc mà không cần quyền AWS.

## 3. Đọc code

| File | Câu hỏi định hướng |
|---|---|
| [../../.github/workflows/ci.yml](../../.github/workflows/ci.yml) | Job nào cần chạy Docker? Job `plan` chỉ chạy khi nào? |
| [../../pyproject.toml](../../pyproject.toml) | Marker `integration` bị loại khỏi `pytest` mặc định bằng cách nào? |
| [week-2 tests/unit/test_pure.py](../../week-2-lakehouse-streaming/pipelines/tests/unit/test_pure.py) | Những gì được test mà không cần Spark? |
| [activation/tests/test_segments.py](../activation/tests/test_segments.py) | Mock psycopg như thế nào để kiểm tra tham số `executemany`? |

## 4. Thực hành

```bash
make lint
make test
make test-integration
```

Chạy CI trên máy bằng [`act`](https://github.com/nektos/act) (cần Docker):

```bash
act pull_request -j python
act pull_request -j terraform --matrix stack:week-1-source-ingestion/infra/stack
```

Cố ý làm đỏ CI:
1. Đổi một assert trong `test_pure.py` rồi chạy `act -j python`: job đỏ đúng ở bước pytest.
2. Thêm khoảng trắng thừa vào một file `.tf` rồi chạy `make lint`: `terraform fmt -check` báo lỗi.

Hoàn tác sau đó.

## 5. Lab tự làm

**Lab 4.1: Integration test xuyên Kafka.** Viết `week-1-source-ingestion/apps/shop-api/tests/test_events_kafka.py` (marker `integration`):
- POST 3 event có `session_id` ngẫu nhiên tới `/events`.
- Dùng `confluent_kafka.DeserializingConsumer` với `AvroDeserializer` đọc topic `shop.clickstream.v1` từ offset cuối (lấy trước khi POST), timeout 20 giây.
- Khẳng định nhận đủ 3 event, đúng `session_id`, và có `received_ts`.

**Lab 4.2: Component test cho silver.** Viết `pipelines/tests/integration/test_silver_cdc.py` (marker `integration`, cần stack tuần 2):
- Tạo namespace tạm `lake.test_<uuid>`.
- Ghi 5 CDC event giả cho bảng `orders` vào một bản sao `cdc_events`, gồm: create, update, update đến trễ có `seq` nhỏ hơn, delete, và trùng lặp.
- Chạy `latest_changes` và `merge_sql` trên đó, rồi khẳng định trạng thái cuối.
- Dọn namespace sau test.

**Lab 4.3: Thêm job CI.**
- Thêm job `contracts` vào `ci.yml`: khởi động schema-registry bằng compose, đăng ký schema từ nhánh `main` (checkout `ref: main` vào thư mục riêng), rồi gọi API compatibility với schema của PR.
- PR làm vỡ BACKWARD compatibility phải bị chặn.

## 6. Tự kiểm tra

1. Vì sao tách logic thuần khỏi I/O giúp test dễ hơn? Lấy ví dụ trong repo.
2. Integration test chậm và dễ "flaky". Làm sao giảm flaky?
3. Checkov `soft_fail: true` có hợp lý không? Khi nào nên đổi thành `false`?
4. Data test có thay được code test không?
5. Vì sao job `plan` cần quyền `id-token: write`?

## 7. Hoàn thành khi

- [ ] `make lint test test-integration` đều xanh.
- [ ] Đã chạy được ít nhất một job CI bằng `act`.
- [ ] Lab 4.1 pass; Lab 4.3 chặn được schema không tương thích.

## Đọc thêm

- [GitHub Actions: Security hardening with OIDC](https://docs.github.com/en/actions/security-for-github-actions/security-hardening-your-deployments/about-security-hardening-with-openid-connect)
- [nektos/act](https://nektosact.com/)
- [checkov](https://www.checkov.io/), [tflint](https://github.com/terraform-linters/tflint)
