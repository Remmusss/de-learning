# Ngày 6: Xử lý dữ liệu trên AWS

**Kết quả cuối ngày:** stack tuần 2 plan được trên nền tuần 1. Bạn giải thích được đường đi của clickstream và CDC trên AWS, và cải thiện Lambda để xử lý lỗi theo từng record.

## 1. Mục tiêu

- Đọc output của stack khác bằng `terraform_remote_state`; gắn thêm quyền vào role của stack khác.
- Glue Data Catalog làm Iceberg catalog; Firehose ghi thẳng vào bảng Iceberg.
- Lambda với Kinesis event source mapping: batching, bisect khi lỗi, partial batch response, on-failure destination.
- DynamoDB: thiết kế key cho time series, atomic counter (`ADD`), TTL.
- EMR Serverless: application, auto start/stop, job run, đóng gói code Python cho Spark.

## 2. Lý thuyết

### 2.1 Bản đồ local và AWS của tuần 2

| Local | AWS |
|---|---|
| Spark Connect (`stream_to_bronze`) | **Firehose → Iceberg**: không cần viết code ingestion cho clickstream |
| Spark (`cdc_to_bronze` đọc Kafka) | EMR Serverless đọc Parquet do DMS ghi ở `landing/dms/` (file source cộng checkpoint) |
| Iceberg JDBC catalog | Glue Data Catalog (database `ecom_dp_bronze`, `ecom_dp_silver`, …) |
| PyFlink → Postgres `serving.kpi_1m` | Lambda → DynamoDB `ecom-dp-realtime-kpi` |
| `ECOM_ENV=local` | `ECOM_ENV=aws`: `Config.ns()` thêm tiền tố `ecom_dp_` |

### 2.2 Lambda + Kinesis đúng cách

- `batch_size = 500`, `maximum_batching_window_in_seconds = 10`: gom batch để giảm số lần gọi.
- **Poison pill:** một record hỏng làm cả batch lỗi, và Lambda retry mãi trong khi shard bị kẹt (iterator age tăng). Có ba lớp phòng thủ:
  1. `function_response_types = ["ReportBatchItemFailures"]`: báo đúng record lỗi để Lambda chỉ retry từ record đó.
  2. `bisect_batch_on_function_error`: chia đôi batch để cô lập record lỗi.
  3. `maximum_retry_attempts = 3` kèm `destination_config.on_failure`: sau 3 lần thì ghi metadata của batch vào SQS DLQ và đi tiếp.
- **Reserved concurrency** giới hạn số Lambda chạy đồng thời để không đè chết DynamoDB.

### 2.3 DynamoDB cho KPI

- Key: `pk = "kpi_1m"`, `sk = ISO minute`. Query 60 phút gần nhất là một lần `Query` với `ScanIndexForward = false`.
- `UpdateItem` với `ADD`: cộng dồn nguyên tử, cho phép nhiều Lambda song song ghi cùng một phút. `sessions` là String Set, nên đếm phiên phân biệt bằng hợp tập hợp.
- `ttl` trên `expires_at` để tự xoá sau 7 ngày, miễn phí.
- Lưu ý: hot partition. Tất cả ghi vào cùng `pk = kpi_1m`, ổn ở quy mô học. Ở quy mô lớn, thêm hậu tố shard cho `pk`.

### 2.4 EMR Serverless

- Application khai báo release `emr-7.x` (Spark 3.5, Iceberg có sẵn), kiến trúc ARM64 (Graviton, rẻ hơn), tự dừng sau 10 phút rảnh, và có trần capacity.
- Code: `pipelines.zip` (thư viện) cùng `run.py` (entrypoint) được Terraform upload lên `artifacts/pipelines/`. Job run truyền `--py-files` và `spark.jars=/usr/share/aws/iceberg/lib/iceberg-spark3-runtime.jar`.
- Python trên EMR 7 là 3.9, nên code Spark trong `pipelines` giữ tương thích 3.9 (`from __future__ import annotations`, không dùng `StrEnum` hay `match`).

### 2.5 Gắn quyền xuyên stack

Stack tuần 2 thêm `aws_iam_role_policy "week2-realtime-kpis"` vào **task role của shop-api** (lấy tên từ remote state) để API đọc được DynamoDB. Mỗi tuần mở thêm đúng phần quyền mà tính năng mới cần.

## 3. Đọc code

| File | Câu hỏi định hướng |
|---|---|
| [infra/stack/remote_state.tf](../infra/stack/remote_state.tf) | Stack tuần 2 cần những output nào của tuần 1? |
| [modules/stream_processing/main.tf](../infra/modules/stream_processing/main.tf) | Firehose cần quyền Glue gì? Bảng Iceberg được tạo bằng resource nào? |
| [modules/processing/main.tf](../infra/modules/processing/main.tf) | Job role được quyền gì trên Glue? Vì sao loại `pipelines/streaming/**` khỏi zip? |
| [lambda/realtime_kpi/handler.py](../pipelines/lambda/realtime_kpi/handler.py) | Khi một record hỏng, hàm hiện tại báo lỗi cho bao nhiêu record? |
| [shop_api/analytics_store.py](../../week-1-source-ingestion/apps/shop-api/src/shop_api/analytics_store.py) | `realtime_kpis` đọc DynamoDB thế nào khi `ECOM_ENV=aws`? |

## 4. Thực hành

```bash
make tf-validate WEEK=2
```

Plan cần state của tuần 1 trên S3 (sau khi bạn đã apply tuần 1):

```bash
make tf-init WEEK=2 STATE_BUCKET=ecom-dp-tfstate-<account_id>
make tf-plan WEEK=2 TF_VAR_state_bucket=ecom-dp-tfstate-<account_id>
```

Nếu đã apply tuần 1 và 2, chạy một job trên EMR Serverless:

```bash
APP=$(terraform -chdir=week-2-lakehouse-streaming/infra/stack output -raw emr_application_id)
ROLE=$(terraform -chdir=week-2-lakehouse-streaming/infra/stack output -raw emr_job_role_arn)
ART=$(terraform -chdir=week-2-lakehouse-streaming/infra/stack output -raw artifacts_uri)
WH=$(terraform -chdir=week-1-source-ingestion/infra/stack output -raw warehouse_uri)
aws emr-serverless start-job-run --application-id $APP --execution-role-arn $ROLE --name cdc-to-bronze \
  --job-driver "{\"sparkSubmit\":{\"entryPoint\":\"$ART/run.py\",\"entryPointArguments\":[\"cdc_to_bronze\"],
  \"sparkSubmitParameters\":\"--conf spark.jars=/usr/share/aws/iceberg/lib/iceberg-spark3-runtime.jar --conf spark.submit.pyFiles=$ART/pipelines.zip --conf spark.emr-serverless.driverEnv.ECOM_ENV=aws --conf spark.emr-serverless.driverEnv.ECOM_WAREHOUSE=$WH --conf spark.emr-serverless.driverEnv.ECOM_LANDING_URI=s3://$(terraform -chdir=week-1-source-ingestion/infra/stack output -raw landing_bucket) --conf spark.emr-serverless.driverEnv.ECOM_CHECKPOINT_ROOT=$ART/checkpoints\"}}"
```

Truy vấn bằng workgroup `primary` của Athena (workgroup riêng có từ tuần 3):

```sql
SELECT event_type, count(*) FROM ecom_dp_bronze.clickstream GROUP BY 1;
```

Theo dõi Lambda:

```bash
aws logs tail /aws/lambda/ecom-dp-realtime-kpi --follow
aws dynamodb query --table-name ecom-dp-realtime-kpi --key-condition-expression "pk = :p" \
  --expression-attribute-values '{":p":{"S":"kpi_1m"}}' --no-scan-index-forward --max-items 3
```

Chi phí: Firehose và Lambda tính theo dữ liệu (gần 0 ở quy mô học); EMR Serverless tính theo vCPU-giờ khi job chạy; DynamoDB on-demand. Destroy theo thứ tự `make tf-destroy WEEK=2` rồi mới tới tuần 1.

## 5. Lab tự làm

**Lab 6.1: Lỗi theo từng record cho Lambda.** Hiện tại một record hỏng thì cả batch bị báo lỗi. Sửa `handler.py`:
- Parse từng record; record lỗi đưa `sequenceNumber` vào `batchItemFailures`.
- Record tốt vẫn được cộng vào DynamoDB.
- Đặc biệt: Kinesis checkpoint theo **sequence number nhỏ nhất** bị lỗi, nên chỉ cần báo record lỗi đầu tiên. Đọc tài liệu để hiểu vì sao.
- Viết thêm test trong `tests/unit/test_lambda_handler.py` cho batch gồm 2 record tốt và 1 record hỏng ở giữa.
- Kiểm tra: `make test`.

**Lab 6.2: Đóng gói code có dependency cho EMR.** `pipelines` hiện chỉ dùng thư viện chuẩn. Giả sử cần `requests`: viết script tạo virtualenv tương thích Amazon Linux (dùng `docker run public.ecr.aws/amazonlinux/amazonlinux:2023`) và đóng gói thành `pyspark_venv.tar.gz`. Ghi lại các tham số `spark.archives` và `PYSPARK_PYTHON` cần thiết.

**Lab 6.3: So sánh chi phí.** Ước tính chi phí hằng tháng cho 1 triệu event/ngày theo hai phương án:
- (a) Firehose → Iceberg cộng Lambda.
- (b) MSK Serverless cộng Managed Flink.

Kết luận khi nào nên chuyển từ (a) sang (b).

## 6. Tự kiểm tra

1. Vì sao `ReportBatchItemFailures` quan trọng với Kinesis?
2. DynamoDB `ADD` khác đọc-sửa-ghi ở điểm nào?
3. Tách stack khiến tuần 2 phải gắn quyền vào role của tuần 1. Rủi ro gì, và quản lý thế nào?
4. Vì sao code chạy trên EMR phải giữ tương thích Python 3.9?
5. Firehose → Iceberg thay được phần nào và không thay được phần nào của Spark Structured Streaming?

## 7. Hoàn thành khi

- [ ] `make tf-validate WEEK=2` thành công; hiểu output nào đến từ tuần 1.
- [ ] Lab 6.1 pass test.
- [ ] **Tổng kết tuần 2:** đạt các mục trong [README tuần](../README.md).

## Đọc thêm

- [Lambda with Kinesis: batch item failures](https://docs.aws.amazon.com/lambda/latest/dg/services-kinesis-batchfailurereporting.html)
- [Firehose: Deliver to Apache Iceberg tables](https://docs.aws.amazon.com/firehose/latest/dev/apache-iceberg-destination.html)
- [EMR Serverless: Using Python libraries](https://docs.aws.amazon.com/emr/latest/EMR-Serverless-UserGuide/using-python-libraries.html)
- [DynamoDB: Best practices for designing partition keys](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-partition-key-design.html)
