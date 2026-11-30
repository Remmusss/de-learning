# Tuần 1: Source system và Ingestion

> Mọi pipeline đều bắt đầu từ nơi dữ liệu được **sinh ra**. Tuần này bạn làm chủ hệ thống nguồn: một shop thật với database giao dịch, luồng clickstream và cơ chế CDC. Bạn đưa dữ liệu vào message bus một cách đáng tin cậy, và dựng nền AWS tương đương.

## Kết quả cuối tuần

- Shop chạy local: đặt hàng được, tồn kho trừ đúng khi có nhiều request đồng thời, mọi thay đổi đều đi vào Kafka qua Debezium.
- Clickstream có **data contract** (Avro + Schema Registry), event sai schema được đẩy vào DLQ.
- Hiểu và giải thích được: isolation level, outbox pattern, partition key, consumer lag, replication slot.
- Có stack Terraform tuần 1 `plan` sạch: VPC, KMS, S3, RDS, ECS Fargate, CloudFront, Kinesis, DMS, Budget.

## Lịch học

| Ngày | Chủ đề | File |
|---|---|---|
| 1 | Bức tranh data engineering, kiến trúc project, môi trường local | [day-1-architecture-and-setup.md](docs/day-1-architecture-and-setup.md) |
| 2 | OLTP: chuẩn hoá, index, transaction, isolation, outbox | [day-2-oltp-design.md](docs/day-2-oltp-design.md) |
| 3 | Clickstream, data contract, Avro, Schema Registry | [day-3-events-and-contracts.md](docs/day-3-events-and-contracts.md) |
| 4 | Kafka chuyên sâu và CDC với Debezium | [day-4-kafka-and-cdc.md](docs/day-4-kafka-and-cdc.md) |
| 5 | Nền AWS bằng Terraform: state, KMS, S3, VPC, Budget | [day-5-aws-foundations.md](docs/day-5-aws-foundations.md) |
| 6 | Source system trên AWS: RDS, ECS, CloudFront, Kinesis, DMS | [day-6-source-on-aws.md](docs/day-6-source-on-aws.md) |

## Code của tuần

| Thư mục | Vai trò |
|---|---|
| [apps/shop-api](apps/shop-api) | FastAPI + SQLAlchemy 2 + Alembic. Model OLTP, checkout có lock, outbox, sink Kafka/Kinesis |
| [apps/shop-web](apps/shop-web) | React storefront, tracking clickstream (trang Admin dùng ở tuần 4) |
| [apps/simulator](apps/simulator) | Sinh traffic có funnel, phân phối Zipf, event trễ và trùng |
| [contracts](contracts) | Avro contract `shop.clickstream.v1` |
| [docker](docker) | Postgres (logical replication), RustFS (S3), Kafka KRaft, Schema Registry, Debezium |
| [infra](infra) | `bootstrap` (state bucket) và `stack` với các module security, network, data_lake, alerts, ingestion, source_app, cdc |

## Chạy stack của tuần

```bash
make up WEEK=1
make seed schemas
make simulate
```
