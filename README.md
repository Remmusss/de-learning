# Data Engineering trong 4 tuần, qua một project e-commerce thật

Repo này là một khoá học thực hành bám theo [roadmap.sh/data-engineer](https://roadmap.sh/data-engineer). Bạn không học từng công cụ rời rạc. Thay vào đó, bạn dựng dần **một nền tảng dữ liệu** cho một cửa hàng online, bắt đầu từ database của ứng dụng cho tới dashboard, gợi ý sản phẩm và CI/CD.

Khoá học giả định bạn đã biết Python, SQL, Git, Docker và dòng lệnh cơ bản. Thời lượng khoảng **8 giờ/ngày, 6 ngày/tuần**. Cloud chỉ dùng **AWS**.

## Bắt đầu ngay (15 phút)

1. Cài các công cụ: Docker Desktop (cấp ít nhất 12 GB RAM), Python 3.12, Node 22, GNU make, Terraform ≥ 1.10, AWS CLI v2.
2. Tại thư mục gốc repo, chạy:
   ```bash
   cp .env.example .env
   make venv
   make up WEEK=1
   make seed schemas
   ```
3. Mở http://localhost:5173 (cửa hàng) và http://localhost:8000/docs (API).
4. Mở [week-1-source-ingestion/README.md](week-1-source-ingestion/README.md) rồi bắt đầu **Ngày 1**.

## Cấu trúc khoá học

Mỗi tuần là một thư mục, chứa **code của phần hệ thống được dựng trong tuần đó** và **tài liệu học từng ngày** (`docs/day-N-*.md`). Hạ tầng cộng dồn: tuần N chạy trên nền các tuần trước.

| Tuần | Thư mục | Bạn dựng được gì | Chủ đề roadmap |
|---|---|---|---|
| 1 | [week-1-source-ingestion](week-1-source-ingestion/README.md) | Shop thật (FastAPI + React) sinh dữ liệu OLTP và clickstream; Kafka, Schema Registry, Debezium CDC; nền AWS (VPC, KMS, S3, RDS, ECS, CloudFront, Kinesis, DMS) | RDBMS, indexing, transactions, data generation, APIs, messaging, CDC, IaC, AWS foundations |
| 2 | [week-2-lakehouse-streaming](week-2-lakehouse-streaming/README.md) | Lakehouse Iceberg (bronze/silver), Spark Structured Streaming, MERGE + write-audit-publish, PyFlink real-time; Firehose, Lambda, DynamoDB, EMR Serverless | Data lake, lakehouse, file/table formats, distributed processing, streaming, data quality |
| 3 | [week-3-modeling-orchestration](week-3-modeling-orchestration/README.md) | Mô hình Kimball bằng dbt (SCD2, incremental, contract, unit test), Trino/Athena/Redshift, Airflow 3 theo asset; MWAA | Data modeling, warehousing, transformations, testing, orchestration |
| 4 | [week-4-governance-operations](week-4-governance-operations/README.md) | Reverse ETL, admin dashboard, lineage, Prometheus/Grafana, Lake Formation, CloudWatch, GitHub Actions OIDC, Kubernetes; diễn tập sự cố | Governance, security, observability, serving, CI/CD, containers |

## Kiến trúc khi học xong

```
shop-web ─▶ shop-api ─▶ Postgres ──WAL──▶ Debezium ─▶ Kafka ─────────┐          (tuần 1)
   │            └──────▶ Kafka (Avro + Schema Registry) ─────────────┤
   │                                                                  ▼
   │                 Spark Structured Streaming ─▶ Iceberg bronze ─▶ MERGE + WAP ─▶ silver   (tuần 2)
   │                 PyFlink ─▶ serving.kpi_1m / serving.cart_abandoned                       (tuần 2)
   │                                                                  ▼
   │                 dbt (Trino) ─▶ marts Kimball ◀── Airflow 3 (asset-aware)                 (tuần 3)
   │                                                                  ▼
   └──── admin dashboard / gợi ý sản phẩm ◀── shop-api /analytics ◀── reverse ETL            (tuần 4)

AWS: tuần 1 RDS, ECS, CloudFront, Kinesis, DMS → tuần 2 Firehose → Iceberg, Lambda, EMR Serverless
     → tuần 3 Athena, Redshift, MWAA → tuần 4 Lake Formation, CloudWatch, OIDC CI/CD
```

## Cách học mỗi ngày

Mỗi file ngày có cùng một cấu trúc:

1. **Mục tiêu**: cuối ngày bạn làm được gì.
2. **Lý thuyết**: kiến thức cốt lõi và các trade-off. Đọc kỹ trước khi động vào code.
3. **Đọc code**: những file cụ thể trong repo, kèm câu hỏi định hướng khi đọc.
4. **Thực hành**: chạy theo từng lệnh, có kết quả mong đợi để tự đối chiếu.
5. **Lab tự làm**: bài mở rộng hệ thống mà repo **chưa có lời giải**. Đây là phần học quan trọng nhất.
6. **Tự kiểm tra**: các câu hỏi mà bạn phải trả lời được khi đi phỏng vấn.
7. **Hoàn thành khi**: checklist trước khi sang ngày tiếp theo.

Gợi ý: tạo nhánh git `my-labs` và commit lời giải lab theo từng ngày. Khi bí, đọc lại phần Lý thuyết và code mẫu cùng chủ đề, sau đó mới tra tài liệu chính thức.

## Lệnh dùng hằng ngày

| Lệnh | Ý nghĩa |
|---|---|
| `make up WEEK=n` | Chạy stack local của tuần 1..n (dừng tuần cũ không cần thiết bằng `make down WEEK=4`) |
| `make ps WEEK=n` / `make logs WEEK=n SERVICE=kafka` | Xem trạng thái và log |
| `make simulate` | Sinh traffic cho shop (`ECOM_SIM_USERS`, `ECOM_SIM_DURATION_S` trong `.env`) |
| `make bronze`, `make silver`, `make dbt-build`, `make reverse-etl` | Chạy từng tầng pipeline |
| `make flink-jobs WEEK=2` | Submit job PyFlink |
| `make test`, `make test-integration`, `make lint` | Kiểm thử và lint |
| `make tf-plan WEEK=n` | Plan stack AWS của tuần n |

Tham chiếu nhanh các cổng: shop 5173, API 8000, Kafka UI 8088, RustFS 9001, Trino 8080, Spark UI 4040, Flink 8082, Airflow 8089, Grafana 3000, Prometheus 9090, Marquez 3001.

## AWS và chi phí

Mỗi tuần có một stack Terraform riêng (`week-N/infra/stack`). Các stack nối với nhau qua `terraform_remote_state`. Mặc định bạn **chỉ chạy `plan`**; chỉ `apply` khi đã đọc phần chi phí trong tài liệu của ngày đó. Các dịch vụ đắt (DMS, Redshift, MWAA, NAT) có cờ bật/tắt trong `dev.tfvars`. Budget gửi cảnh báo ở mức 50/80/100%. Học xong thì chạy `make tf-destroy WEEK=n` theo thứ tự 4 → 1.

## Bỏ qua có chủ đích

- Kiến thức nhập môn: Python, SQL, Git, Linux, networking cơ bản.
- Azure và GCP.
- Hadoop MapReduce/HDFS: chỉ so sánh khái niệm với Spark/S3.
- Snowflake/BigQuery: Redshift và Athena đóng vai trò tương đương.
- MongoDB/Cassandra: DynamoDB và Redis đại diện cho nhóm NoSQL.
