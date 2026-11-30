# Ngày 6: Source system trên AWS

**Kết quả cuối ngày:** bạn đối chiếu được từng thành phần local với dịch vụ AWS tương đương, hiểu luồng mạng và luồng quyền của shop trên AWS, và (nếu quyết định apply) có shop chạy thật qua CloudFront, ghi clickstream vào Kinesis và CDC vào S3.

## 1. Mục tiêu

- RDS Postgres cho CDC: parameter group, logical replication, SSL bắt buộc, secret.
- ECS Fargate: task definition, task role và execution role, inject secret, deployment circuit breaker, ECS Exec.
- Đường vào: CloudFront (OAC cho S3, origin ALB) → ALB (chỉ nhận traffic từ CloudFront) → task.
- Kinesis Data Streams: shard, partition key, giới hạn throughput; `PutRecords` có thể thất bại một phần.
- DMS Serverless: CDC từ RDS ra S3 Parquet, cột `Op`, timestamp column, capacity unit.

## 2. Lý thuyết

### 2.1 Bảng đối chiếu local và AWS

| Local | AWS | Ghi chú |
|---|---|---|
| Postgres container | RDS `db.t4g.micro`, `rds.logical_replication=1` | Tham số static, cần reboot sau khi đổi |
| shop-api container | ECS Fargate + ALB | `ECOM_ENV=aws` khiến code chọn `KinesisSink` |
| shop-web (nginx) | S3 + CloudFront (OAC) | `/api/*` được route sang ALB |
| Kafka + Schema Registry | Kinesis + Glue Schema Registry | Kinesis không bắt buộc schema; ta validate bằng `fastavro` trước khi gửi |
| Debezium | DMS Serverless → S3 Parquet | Chỉ CDC bảng; outbox không đi qua DMS |

### 2.2 Hai role của ECS

- **Execution role:** quyền mà *agent* của ECS cần để kéo image từ ECR, ghi log, và đọc secret để inject vào env.
- **Task role:** quyền mà *code của bạn* cần lúc chạy. Tuần 1 chỉ có `kinesis:PutRecords`. Tuần 2 và 3 sẽ **gắn thêm** policy (DynamoDB, Athena) từ stack của tuần đó. Đây là ví dụ thực tế của least privilege tăng dần theo tính năng.

### 2.3 Đường vào an toàn khi chưa có domain

- ALB chỉ mở port 80 cho **managed prefix list** của CloudFront, và listener chỉ forward khi có header `X-Origin-Verify` bí mật do CloudFront gắn. Mọi request khác nhận 403.
- Viewer dùng HTTPS với certificate mặc định của CloudFront. Đoạn CloudFront → ALB là HTTP; khi có domain và ACM certificate, chuyển sang `https-only`.
- Web bucket là private; CloudFront đọc nó qua **Origin Access Control** (SigV4).

### 2.4 Kinesis

- Mỗi shard chịu được 1 MB/s hoặc 1000 record/s khi ghi, và 2 MB/s khi đọc. Chế độ provisioned 1 shard là rẻ nhất cho môi trường học.
- **Partition key** là `session_id`, nên thứ tự được giữ trong phạm vi shard.
- `PutRecords` có thể **thất bại một phần** (`FailedRecordCount > 0`), vì vậy phải retry đúng những record bị lỗi. Xem `KinesisSink._put`.

### 2.5 DMS Serverless

- Đầu ra nằm ở `s3://<landing>/dms/public/<table>/`:
  - file `LOAD*.parquet` cho full load
  - các file CDC theo thời gian
- Cột `Op` (I/U/D) có cả trong full load nhờ `include_op_for_full_load`. Cột `_dms_ts` dùng để sắp thứ tự.
- Tuần 2, `cdc_to_bronze` (nhánh AWS) đọc các file này bằng Spark Structured Streaming kiểu file source, và checkpoint giúp không đọc lại file cũ.
- **Plugin:** `test_decoding` có sẵn trên RDS; `pglogical` cần `shared_preload_libraries`.

### 2.6 Chi phí khi apply (ước tính, ap-southeast-1)

| Thành phần | Mỗi giờ | Cách tiết kiệm |
|---|---|---|
| RDS `db.t4g.micro` | ~0.025 USD | Stop instance khi không học (tự chạy lại sau 7 ngày) |
| ALB | ~0.025 USD + LCU | Destroy cuối ngày |
| Fargate 0.5 vCPU / 1 GB | ~0.03 USD | `desired_count = 0` |
| Kinesis 1 shard | ~0.018 USD | — |
| DMS Serverless (1 DCU min) | ~0.1 USD | `enable_cdc = false` khi không học CDC |
| CloudFront, S3, KMS | gần 0 | — |

## 3. Đọc code

| File | Câu hỏi định hướng |
|---|---|
| [modules/source_app/database.tf](../infra/modules/source_app/database.tf) | Vì sao `apply_method = "pending-reboot"` cho logical replication? Secret chứa những khoá nào và ai đọc nó? |
| [modules/source_app/api.tf](../infra/modules/source_app/api.tf) | Security group của ALB và của task trỏ vào nhau thế nào? Biến môi trường nào chỉ có trên AWS? |
| [modules/source_app/web.tf](../infra/modules/source_app/web.tf) | Behavior `/api/*` dùng cache policy và origin request policy nào? Vì sao? |
| [modules/ingestion/main.tf](../infra/modules/ingestion/main.tf) | Schema trong Glue Schema Registry lấy từ đâu? |
| [modules/cdc/main.tf](../infra/modules/cdc/main.tf) | Vì sao cần role tên chính xác `dms-vpc-role`? |
| [sinks/kinesis.py](../apps/shop-api/src/shop_api/sinks/kinesis.py) | Khi nào raise lỗi? Mỗi record kết thúc bằng ký tự gì, và vì sao? |

## 4. Thực hành

### 4.1 Plan và đọc chi tiết

```bash
make tf-plan WEEK=1 IMAGE_TAG=dev
terraform -chdir=week-1-source-ingestion/infra/stack show -no-color week.tfplan | grep -A20 'aws_ecs_task_definition.api'
```

Nếu chưa có S3 backend thì dùng cách override local ở Ngày 5.

### 4.2 Apply tuần 1 (tuỳ chọn, có chi phí)

```bash
make tf-bootstrap
make tf-init WEEK=1 STATE_BUCKET=ecom-dp-tfstate-<account_id>
make tf-plan WEEK=1 IMAGE_TAG=$(date +%Y%m%d%H%M)
make tf-apply WEEK=1
make aws-push-api IMAGE_TAG=<cùng tag>
make aws-deploy-web
```

Lần apply đầu, ECS service sẽ chờ tới khi image có trong ECR; circuit breaker sẽ rollback nếu task không lên.

Seed dữ liệu bằng một task chạy một lần (xem step "seed catalog" trong [deploy.yml](../../.github/workflows/deploy.yml)). Sau đó:

```bash
URL=$(terraform -chdir=week-1-source-ingestion/infra/stack output -raw shop_url)
curl -s $URL/api/health
ECOM_SHOP_API_URL=$URL/api ECOM_SIM_USERS=5 ECOM_SIM_DURATION_S=120 .venv/Scripts/python -m simulator.main
aws kinesis describe-stream-summary --stream-name ecom-dp-clickstream
aws s3 ls s3://$(terraform -chdir=week-1-source-ingestion/infra/stack output -raw landing_bucket)/dms/public/ --recursive | head
```

Gỡ lỗi task bằng ECS Exec:

```bash
aws ecs execute-command --cluster ecom-dp --task <task-id> --container shop-api --interactive --command "sh"
```

### 4.3 Dọn dẹp cuối ngày nếu đã apply

```bash
make tf-destroy WEEK=1 IMAGE_TAG=<tag>
```

## 5. Lab tự làm

**Lab 6.1: Test retry của `KinesisSink`.** Viết unit test dùng `botocore.stub.Stubber`:
- Lần gọi đầu trả `FailedRecordCount = 1` cho record thứ 2; lần sau trả thành công.
- Khẳng định lần gọi thứ hai chỉ chứa đúng 1 record.
- Viết thêm test khi cả 3 lần đều lỗi thì raise `RuntimeError`.
- Kiểm tra: `make test`.

**Lab 6.2: Đổi sang `KinesisSink` ở local.** Chạy shop-api trên host với `ECOM_ENV=aws` trỏ tới stream thật (nếu đã apply) hoặc LocalStack (tự tìm hiểu).
- Ghi lại sự khác nhau về mô hình đọc giữa Kinesis và Kafka: shard iterator so với consumer group.

**Lab 6.3: Runbook "đổi tham số RDS".** Viết các bước an toàn để bật `rds.logical_replication` cho một database production đang chạy: maintenance window, reboot, kiểm tra `wal_level`, rủi ro với replica. Lưu vào ghi chú cá nhân của bạn.

## 6. Tự kiểm tra

1. Execution role và task role khác nhau thế nào? Lỗi `AccessDenied` khi đọc secret lúc container khởi động thuộc role nào?
2. Vì sao ALB chỉ mở cho prefix list của CloudFront mà vẫn cần header bí mật?
3. Một shard Kinesis nhận được bao nhiêu event/giây? Simulator 50 user có vượt không?
4. DMS và Debezium: ưu nhược điểm khi CDC sang S3?
5. Vì sao `KinesisSink` thêm `\n` vào cuối mỗi record?

## 7. Hoàn thành khi

- [ ] Hoàn thành bảng đối chiếu local và AWS bằng chính lời của bạn.
- [ ] Plan tuần 1 sạch; nếu đã apply thì shop chạy qua CloudFront và DMS ghi file vào landing (sau đó đã destroy).
- [ ] Lab 6.1 pass.
- [ ] **Tổng kết tuần 1:** checklist trong [README tuần](../README.md) đã đạt.

## Đọc thêm

- [Amazon ECS task IAM roles](https://docs.aws.amazon.com/AmazonECS/latest/developerguide/task-iam-roles.html)
- [Restrict access to ALB from CloudFront](https://docs.aws.amazon.com/AmazonCloudFront/latest/DeveloperGuide/restrict-access-to-load-balancer.html)
- [Kinesis Data Streams quotas](https://docs.aws.amazon.com/streams/latest/dev/service-sizes-and-limits.html)
- [DMS: Using Amazon S3 as a target](https://docs.aws.amazon.com/dms/latest/userguide/CHAP_Target.S3.html)
