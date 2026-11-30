# Tuần 2: Lakehouse, batch processing và stream processing

> Dữ liệu đã nằm trên Kafka. Tuần này bạn biến nó thành **bảng phân tích đáng tin cậy** trên object storage (Iceberg), xử lý bằng Spark, và tính số liệu real-time bằng Flink. Sau đó bạn dựng phần tương đương trên AWS: Firehose, Lambda, DynamoDB, EMR Serverless.

## Kết quả cuối tuần

- Bronze (append-only, replay được) và silver (đã khử trùng, đúng kiểu, áp dụng CDC) trên Iceberg. Trino và Spark cùng đọc được.
- Silver chỉ được publish khi qua quality gate (write-audit-publish bằng branch của Iceberg).
- Giải thích và tối ưu được job Spark (AQE, skew, small files, compaction).
- PyFlink tính KPI theo phút và phát hiện giỏ hàng bị bỏ bằng event time, watermark và state.
- Stack Terraform tuần 2 `validate` và `plan` được trên nền tuần 1.

## Lịch học

| Ngày | Chủ đề | File |
|---|---|---|
| 1 | Lakehouse, Parquet, Iceberg internals, catalog | [day-1-lakehouse-and-iceberg.md](docs/day-1-lakehouse-and-iceberg.md) |
| 2 | Spark Structured Streaming: Kafka → bronze | [day-2-bronze-ingestion.md](docs/day-2-bronze-ingestion.md) |
| 3 | Silver: CDC MERGE, dedupe, late data, write-audit-publish | [day-3-silver-and-wap.md](docs/day-3-silver-and-wap.md) |
| 4 | Hiệu năng Spark và bảo trì bảng | [day-4-spark-performance.md](docs/day-4-spark-performance.md) |
| 5 | Stream processing với PyFlink | [day-5-flink-streaming.md](docs/day-5-flink-streaming.md) |
| 6 | Xử lý dữ liệu trên AWS: Firehose, Lambda, EMR Serverless | [day-6-processing-on-aws.md](docs/day-6-processing-on-aws.md) |

## Code của tuần

| Thư mục | Vai trò |
|---|---|
| [pipelines/src/pipelines/common](pipelines/src/pipelines/common) | Config theo môi trường, SparkSession (Spark Connect local / EMR), DDL bảng, write-audit-publish |
| [pipelines/src/pipelines/ingestion](pipelines/src/pipelines/ingestion) | `cdc_to_bronze`, `stream_to_bronze`, `fx_rates` |
| [pipelines/src/pipelines/transforms](pipelines/src/pipelines/transforms) | `silver_cdc`, `silver_clickstream` |
| [pipelines/src/pipelines/quality](pipelines/src/pipelines/quality) | Framework kiểm tra chất lượng dữ liệu (một lần quét) |
| [pipelines/src/pipelines/maintenance](pipelines/src/pipelines/maintenance) | Compaction, expire snapshots |
| [pipelines/src/pipelines/streaming](pipelines/src/pipelines/streaming) | PyFlink: `kpi_job`, `session_job` |
| [pipelines/lambda/realtime_kpi](pipelines/lambda/realtime_kpi) | Lambda Kinesis → DynamoDB |
| [docker](docker) | Spark Connect, Trino, Flink |
| [infra](infra) | Stack tuần 2: lakehouse (Glue), stream_processing, processing (EMR) |

## Chạy stack của tuần

```bash
make up WEEK=2
make bronze && make silver
make flink-jobs WEEK=2
```
