# Ngày 2: Observability cho nền tảng dữ liệu

**Kết quả cuối ngày:** khi một thứ hỏng (consumer chậm, checkpoint lỗi, API lỗi 5xx, dữ liệu trễ), bạn biết trong vài phút qua dashboard và alert, và biết bắt đầu điều tra từ đâu.

## 1. Mục tiêu

- Ba trụ cột: metrics, logs, traces. Data observability: freshness, volume, schema, distribution, lineage.
- Phương pháp RED (rate, errors, duration) cho service, và USE (utilization, saturation, errors) cho tài nguyên.
- SLI, SLO, error budget cho pipeline dữ liệu (ví dụ: 99% ngày có marts sẵn sàng trước 7:00).
- Prometheus: pull model, exporter, PromQL, alert rule. Grafana: datasource, dashboard as code.
- AWS: CloudWatch metrics và alarm, dashboard, SNS; các metric quan trọng (IteratorAge, OldestReplicationSlotLag, DeliveryToIceberg.Success).

## 2. Lý thuyết

### 2.1 Metric nào quan trọng nhất

| Thành phần | Metric | Vì sao |
|---|---|---|
| Kafka consumer | `kafka_consumergroup_lag` | Lag tăng nghĩa là xử lý không theo kịp, dữ liệu trễ |
| Kafka DLQ | offset của `shop.clickstream.dlq` | Dữ liệu vi phạm contract |
| Flink | `numberOfFailedCheckpoints`, `numRestarts`, `lastCheckpointDuration` | Mất exactly-once, job không ổn định |
| shop-api | `http_requests_total{status="5xx"}`, latency histogram | Trải nghiệm khách hàng |
| Airflow | `ti_failures`, thời lượng DAG run | Pipeline batch hỏng hoặc chậm |
| Postgres | replication slot lag | Đĩa sắp đầy vì WAL |
| Dữ liệu | freshness (`max(received_ts)`), volume | Pipeline "xanh" nhưng dữ liệu cũ hoặc thiếu |
| AWS Lambda | `IteratorAge` | Lambda đọc Kinesis bị tụt lại |

### 2.2 Alert tốt

- Alert theo **triệu chứng** người dùng cảm nhận (lag, freshness, lỗi 5xx), không alert theo nguyên nhân (CPU 80%).
- Có `for:` để tránh nhiễu nhất thời. Có `severity`. Có annotation chỉ tới runbook.
- Mỗi alert phải có hành động cụ thể. Alert không ai xử lý sẽ dạy cả team bỏ qua alert.

### 2.3 Pipeline cho metrics

```
shop-api /metrics ─┐
kafka-exporter ────┤
flink :9249 ───────┼──▶ Prometheus (scrape 15s, rule) ──▶ Grafana (dashboard)
statsd-exporter ◀── Airflow (StatsD)                   └─▶ alert (Alertmanager / Lab)
Postgres serving ───────────────────────────────────────▶ Grafana (bảng KPI, giỏ hàng bị bỏ)
```

## 3. Đọc code

| File | Câu hỏi định hướng |
|---|---|
| [docker/prometheus/prometheus.yml](../docker/prometheus/prometheus.yml) | Có những job scrape nào? |
| [docker/prometheus/alerts.yml](../docker/prometheus/alerts.yml) | Alert nào có `for:`, alert nào không? Vì sao? |
| [docker/grafana/dashboards/platform.json](../docker/grafana/dashboards/platform.json) | Panel nào lấy dữ liệu từ Postgres thay vì Prometheus? |
| [week-1 shop_api/main.py](../../week-1-source-ingestion/apps/shop-api/src/shop_api/main.py) | `Instrumentator` loại trừ endpoint nào khỏi metrics, và vì sao? |
| [infra/modules/observability/main.tf](../infra/modules/observability/main.tf) | Alarm nào dùng `LessThanThreshold`? `treat_missing_data` để làm gì? |

## 4. Thực hành

```bash
make up WEEK=4
make flink-jobs WEEK=2
make simulate
```

- **Prometheus** (http://localhost:9090), mục **Status → Targets**: mọi target phải ở trạng thái UP (shop-api, kafka, flink, airflow).
- **Grafana** (http://localhost:3000), mở dashboard **Data Platform → Ecom data platform**.

Thử PromQL:

```promql
sum by (consumergroup) (kafka_consumergroup_lag)
sum(rate(http_requests_total[1m])) by (handler)
histogram_quantile(0.95, sum(rate(http_request_duration_seconds_bucket[5m])) by (le, handler))
flink_jobmanager_job_lastCheckpointDuration
```

Tạo lag có chủ đích:
1. Cancel job `kpi_1m` trong Flink UI, rồi chạy `make simulate`.
2. Panel "Kafka consumer lag" của group `flink-kpi-1m` tăng dần. Sau 5 phút, alert `ClickstreamConsumerLag` chuyển sang Pending rồi Firing (xem ở **Alerts** trong Prometheus).
3. Submit lại job: lag giảm về 0.

## 5. Lab tự làm

**Lab 2.1: Business metric trong shop-api.**
- Thêm counter `shop_orders_created_total{currency}` và histogram `shop_checkout_amount_usd` bằng `prometheus_client`, ghi nhận trong `services.checkout`.
- Thêm panel "Đơn hàng mỗi phút theo tiền tệ" vào `platform.json`.
- Kiểm tra: `curl localhost:8000/metrics | grep shop_orders_created_total`.

**Lab 2.2: Freshness như một metric.**
- Viết exporter nhỏ (FastAPI hoặc `prometheus_client.start_http_server`) chạy trong compose tuần 4. Mỗi 60 giây, nó truy vấn Trino lấy `max(received_ts)` của `silver.clickstream` và `max(_ingested_at)` của `silver.orders`, rồi expose gauge `data_freshness_seconds{table}`.
- Thêm alert `DataStale` khi giá trị vượt 3600 trong 10 phút.

**Lab 2.3: Alertmanager.** Thêm service `alertmanager` (`prom/alertmanager:v0.28.0`), cấu hình Prometheus gửi alert tới nó, và route alert `severity=critical` tới webhook (ví dụ một container `mendhak/http-https-echo` để thấy payload).

**Lab 2.4: SLO.**
- Định nghĩa SLO cho dashboard: "95% request `/analytics/daily-sales` dưới 500 ms trong 30 ngày".
- Viết PromQL cho SLI và cho error budget còn lại.

## 6. Tự kiểm tra

1. RED và USE khác nhau thế nào? Áp dụng cho thành phần nào?
2. Vì sao alert lag tốt hơn alert CPU của consumer?
3. Pipeline chạy thành công nhưng dữ liệu vẫn sai. Metric nào giúp phát hiện?
4. `for: 5m` trong alert rule có tác dụng gì?
5. `treat_missing_data = notBreaching` có thể che giấu vấn đề gì?

## 7. Hoàn thành khi

- [ ] Mọi target trên Prometheus đều UP; dashboard Grafana có dữ liệu.
- [ ] Đã quan sát alert lag Firing rồi Resolved.
- [ ] Lab 2.1 và 2.2 hoàn thành.

## Đọc thêm

- [Google SRE Book: Monitoring distributed systems](https://sre.google/sre-book/monitoring-distributed-systems/)
- [Prometheus: Alerting rules](https://prometheus.io/docs/prometheus/latest/configuration/alerting_rules/)
- [Flink metrics](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/metrics/)
