# Ngày 5: Continuous delivery và Kubernetes

**Kết quả cuối ngày:** bạn hiểu và cấu hình được luồng deploy không dùng access key (GitHub OIDC), apply hạ tầng theo tuần, và chạy shop-api trên Kubernetes local với rolling update, autoscaling và probe.

## 1. Mục tiêu

- GitHub OIDC → IAM role: trust policy với `aud` và `sub`, tách role cho plan và apply, GitHub environment làm cổng phê duyệt.
- Image bất biến (tag bằng git SHA, ECR `IMMUTABLE`), quét lỗ hổng khi push, lifecycle policy.
- Chiến lược deploy trên ECS: rolling, circuit breaker và rollback; seed và migration bằng one-off task.
- Kubernetes: Pod, Deployment, Service, ConfigMap, HPA, PodDisruptionBudget, probe, securityContext, resource request và limit.
- Helm: chart, values, template; kind cho cluster local.

## 2. Lý thuyết

### 2.1 Vì sao OIDC

Access key dài hạn trong GitHub Secrets có thể bị lộ, không tự hết hạn và khó xoay vòng. Với OIDC:
1. Workflow xin GitHub một JWT ngắn hạn.
2. AWS STS xác minh token với provider `token.actions.githubusercontent.com`.
3. Trust policy kiểm tra `sub`:
   - role plan nhận `repo:owner/repo:pull_request` và mọi nhánh
   - role apply chỉ nhận `repo:owner/repo:environment:dev`
4. STS trả về credential tạm, khoảng 1 giờ.

GitHub environment `dev` có thể yêu cầu reviewer phê duyệt trước khi job apply chạy.

### 2.2 Luồng deploy của repo

`deploy.yml` chạy thủ công và cho chọn "apply đến tuần N":
1. Tạo ECR (`-target`) để có chỗ push image. Đây là bài toán "con gà và quả trứng".
2. Build và push image `:<git-sha>`.
3. Apply stack tuần 1..N theo thứ tự.
4. Chờ ECS service ổn định, chạy one-off task để migrate và seed.
5. Build web với `VITE_API_URL=/api`, sync lên S3 (asset immutable cache 1 năm, `index.html` no-cache), invalidate CloudFront.
6. Smoke test `/api/health` và `/api/products`.

### 2.3 Kubernetes tối thiểu cần biết

| Object | Vai trò trong chart |
|---|---|
| Deployment | 2 replica, rolling update `maxUnavailable: 0` để deploy không downtime |
| readinessProbe | Chỉ nhận traffic khi `/health` OK |
| livenessProbe | Restart khi container treo |
| resources | request để scheduler xếp pod; limit memory để chặn rò rỉ |
| securityContext | non-root, drop ALL capability, seccomp RuntimeDefault |
| HPA | 2–5 pod theo CPU 70% |
| PDB | `minAvailable: 1` khi drain node |
| ConfigMap | Cấu hình qua biến môi trường; secret thật dùng `Secret` / External Secrets |

ECS và Kubernetes giải cùng một bài toán: ECS đơn giản và gắn với AWS; Kubernetes linh hoạt, có hệ sinh thái lớn, nhưng chi phí vận hành cao hơn. EKS bị bỏ qua trong khoá này vì chi phí control plane (khoảng 73 USD/tháng).

## 3. Đọc code

| File | Câu hỏi định hướng |
|---|---|
| [infra/modules/cicd/main.tf](../infra/modules/cicd/main.tf) | Điều kiện `sub` của hai role khác nhau thế nào? Guardrail của role apply chặn những gì? |
| [../../.github/workflows/deploy.yml](../../.github/workflows/deploy.yml) | Vì sao `terraform_wrapper: false`? Seed chạy bằng cơ chế gì? |
| [deploy/helm/shop-api](../deploy/helm/shop-api) | Probe trỏ tới đâu? Pod chạy với UID nào? |
| [week-1 modules/source_app/api.tf](../../week-1-source-ingestion/infra/modules/source_app/api.tf) | `deployment_circuit_breaker` làm gì khi image lỗi? |

## 4. Thực hành

### 4.1 Kubernetes local

Cài kind và helm (Windows: `winget install Kubernetes.kind Helm.Helm`; macOS: `brew install kind helm`). Cần stack tuần 1 đang chạy, vì pod kết nối tới Postgres và Kafka trên host qua `host.docker.internal`.

```bash
make k8s-up
kubectl get pods,svc,hpa,pdb
curl -s localhost:8180/health
kubectl describe deploy shop-api | grep -A5 -i strategy
```

Rolling update và rollback:

```bash
kubectl set env deploy/shop-api ECOM_API_PREFIX=/broken
kubectl rollout status deploy/shop-api --timeout=60s
kubectl rollout undo deploy/shop-api
```

Lần rollout đầu không hoàn tất vì readiness probe `/health` thất bại. Pod cũ vẫn phục vụ nhờ `maxUnavailable: 0`.

Kiểm tra bảo mật pod:

```bash
kubectl exec deploy/shop-api -- id
```

Kết quả là `uid=10001`, không phải root. Dọn dẹp bằng `make k8s-down`.

### 4.2 OIDC (đọc và plan)

```bash
make tf-validate WEEK=4
grep -n "token.actions" week-4-governance-operations/infra/modules/cicd/main.tf
```

Khi đã có repo GitHub và apply tuần 1–4, cấu hình **Variables**: `AWS_REGION`, `AWS_PLAN_ROLE_ARN`, `AWS_APPLY_ROLE_ARN`, `TF_STATE_BUCKET`, `TF_STATE_KMS_KEY_ARN`, `ALERT_EMAIL`. Tạo environment `dev` có required reviewer, rồi chạy workflow **deploy** với `up_to_week = 1`.

## 5. Lab tự làm

**Lab 5.1: Bí mật trong Kubernetes.** Chuyển `ECOM_DATABASE_URL` khỏi ConfigMap sang `Secret` (template `secret.yaml`, giá trị qua `--set-string`). Thêm `checksum/config` annotation để pod restart khi config đổi. Kiểm tra: `kubectl get secret`, và pod restart sau khi đổi giá trị.

**Lab 5.2: Migration tách khỏi khởi động app.** Hiện tại container chạy `alembic upgrade head` mỗi lần khởi động. Với nhiều replica, việc này có thể gây đua migration.
- Tạo Helm `Job` hook `pre-install,pre-upgrade` chạy migration.
- Đổi `CMD` của container chỉ còn chạy uvicorn. Trên ECS, chuyển sang one-off task (như bước seed).

**Lab 5.3: Pin action theo SHA.** Thay mọi `uses: …@v4` trong workflow bằng commit SHA kèm comment phiên bản (best practice supply-chain). Thêm Dependabot (`.github/dependabot.yml`) cho `github-actions`, `pip`, `npm`, `terraform`.

## 6. Tự kiểm tra

1. OIDC an toàn hơn access key ở những điểm nào? Claim `sub` dùng để làm gì?
2. Vì sao tách role plan (read-only) và role apply?
3. Readiness và liveness khác nhau thế nào? Liveness đặt sai gây hậu quả gì?
4. Vì sao image tag phải immutable?
5. ECS và Kubernetes: chọn cái nào cho team 3 người?

## 7. Hoàn thành khi

- [ ] shop-api chạy trên kind; đã thấy rollout bị kẹt và rollback thành công.
- [ ] Giải thích được trust policy của hai role CI.
- [ ] Lab 5.1 và 5.2 hoàn thành.

## Đọc thêm

- [Configuring OpenID Connect in AWS](https://docs.github.com/en/actions/security-for-github-actions/security-hardening-your-deployments/configuring-openid-connect-in-amazon-web-services)
- [Kubernetes: Configure liveness, readiness probes](https://kubernetes.io/docs/tasks/configure-pod-container/configure-liveness-readiness-startup-probes/)
- [Helm: Chart best practices](https://helm.sh/docs/chart_best_practices/)
