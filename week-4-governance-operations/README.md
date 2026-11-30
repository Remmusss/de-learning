# Tuần 4: Governance, observability, serving và vận hành

> Pipeline chạy được mới là một nửa. Tuần cuối biến nó thành **hệ thống có thể vận hành**:
> - dữ liệu quay lại phục vụ sản phẩm (reverse ETL)
> - biết ai được xem gì và dữ liệu đến từ đâu (governance, lineage)
> - biết khi nào hỏng (observability)
> - thay đổi an toàn (test, CI/CD)
> - chạy được trên Kubernetes
>
> Tuần kết thúc bằng các bài diễn tập sự cố.

## Kết quả cuối tuần

- Storefront hiển thị gợi ý sản phẩm theo phân khúc RFM; admin dashboard có số liệu real-time và theo ngày.
- Lineage của Spark và Airflow hiển thị trên Marquez; PII được hash ở marts; analyst chỉ đọc được bảng `public` (Lake Formation).
- Grafana có dashboard Kafka lag, Flink checkpoint, KPI; Prometheus có alert rule; CloudWatch có alarm và dashboard.
- CI: lint, unit, integration, dbt parse, Terraform validate, tflint, checkov. CD: GitHub OIDC, apply theo tuần.
- shop-api chạy trên kind bằng Helm (Deployment, HPA, PDB, probe, securityContext).
- Hoàn thành 6 bài diễn tập sự cố và có runbook.

## Lịch học

| Ngày | Chủ đề | File |
|---|---|---|
| 1 | Governance, bảo mật, PII, lineage | [day-1-governance-and-lineage.md](docs/day-1-governance-and-lineage.md) |
| 2 | Observability: metrics, alert, SLO | [day-2-observability.md](docs/day-2-observability.md) |
| 3 | Serving và reverse ETL | [day-3-serving-and-reverse-etl.md](docs/day-3-serving-and-reverse-etl.md) |
| 4 | Chiến lược test và CI | [day-4-testing-and-ci.md](docs/day-4-testing-and-ci.md) |
| 5 | CD với GitHub OIDC; Kubernetes và Helm | [day-5-cd-and-kubernetes.md](docs/day-5-cd-and-kubernetes.md) |
| 6 | Capstone: diễn tập sự cố, chi phí, dọn dẹp | [day-6-capstone-drills.md](docs/day-6-capstone-drills.md) |

## Code của tuần

| Thư mục | Vai trò |
|---|---|
| [activation](activation) | Reverse ETL: `mart_customer_segments` → `serving.customer_segments` |
| [dags](dags) | DAG `reverse_etl` (lịch theo asset `MARTS`) |
| [docker](docker) | Prometheus (+ alert rule), Grafana (datasource + dashboard), kafka-exporter, statsd-exporter, Marquez; bật OpenLineage cho Spark và Airflow |
| [deploy](deploy) | kind + Helm chart của shop-api |
| [infra](infra) | Stack tuần 4: governance (Lake Formation), observability (CloudWatch), activation_deploy, cicd (GitHub OIDC) |
| [../.github/workflows](../.github/workflows) | `ci.yml`, `deploy.yml` |

## Chạy stack của tuần

```bash
make up WEEK=4
make pipeline
```

Giao diện: Grafana http://localhost:3000, Prometheus http://localhost:9090, Marquez http://localhost:3001, Admin http://localhost:5173/admin.
