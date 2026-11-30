# Ngày 5: Nền AWS bằng Terraform

**Kết quả cuối ngày:** bạn đọc hiểu mọi resource trong stack tuần 1, chạy được `terraform plan` trên tài khoản của mình, và giải thích được vì sao từng thiết lập bảo mật tồn tại.

## 1. Mục tiêu

- Infrastructure as Code: state, lock, plan/apply, module, biến, output.
- Chia hạ tầng thành **stack theo tầng**, nối với nhau qua `terraform_remote_state`.
- KMS CMK và key policy; mã hoá ở mọi nơi.
- Baseline bảo mật S3: chặn public, ownership enforced, chỉ cho TLS, SSE-KMS kèm bucket key, versioning, lifecycle, access log.
- VPC không cần NAT: public/private subnet, gateway endpoint, flow log.
- Chặn chi phí: tag, AWS Budgets, cảnh báo qua SNS.

## 2. Lý thuyết

### 2.1 Terraform state

- State là bản đồ giữa code và tài nguyên thật. Mất state thì Terraform không còn biết mình quản lý gì.
- **Remote state** trên S3 có versioning và mã hoá. **Lock** chống hai người cùng apply. Từ Terraform 1.10, S3 lock trực tiếp bằng file `.tflock` (`use_lockfile = true`), không cần DynamoDB nữa.
- State có thể chứa bí mật (ví dụ mật khẩu RDS từ `random_password`), nên bucket state phải KMS, chỉ cho TLS, và giới hạn quyền truy cập. Với Terraform ≥ 1.11, nên dùng thuộc tính write-only (`password_wo`) để bí mật không bao giờ vào state.
- **Bootstrap:** bucket state được tạo bằng một stack riêng có state local ([infra/bootstrap](../infra/bootstrap/main.tf)). Đây là bài toán "con gà và quả trứng".

### 2.2 Stack theo tầng

```
week-1/stack  (nền + nguồn)        key: week-1/terraform.tfstate
   ▲ remote_state
week-2/stack  (lakehouse + stream) key: week-2/terraform.tfstate
   ▲
week-3/stack  (query + warehouse + MWAA)
   ▲
week-4/stack  (governance + observability + CI/CD)
```

Tầng dưới ít thay đổi, tầng trên thay đổi thường xuyên. Tách stack giúp:
- giảm blast radius
- plan nhanh hơn
- phân quyền theo nhóm

Nhược điểm: thứ tự apply/destroy phải tuân thủ, và output của tầng dưới trở thành API cho tầng trên.

### 2.3 KMS

- Một CMK có `enable_key_rotation = true` dùng chung cho dữ liệu của project.
- Key policy cấp quyền cho tài khoản (root), cho CloudWatch Logs (kèm điều kiện encryption context), và cho CloudWatch/Budgets để publish vào SNS đã mã hoá.
- Các service khác (S3, Kinesis, DynamoDB, Secrets Manager, RDS) dùng key thông qua **IAM policy của role**: role phải có `kms:Decrypt` / `kms:GenerateDataKey` trên key.
- **Bucket key** giảm tới 99% số lần gọi KMS, nên giảm chi phí đáng kể với data lake.

### 2.4 Baseline S3

| Thiết lập | Chống lại |
|---|---|
| Public access block (4 cờ) | Lộ dữ liệu do lỡ tay |
| `BucketOwnerEnforced` | ACL rối rắm, object thuộc tài khoản khác |
| Bucket policy `aws:SecureTransport = false → Deny` | Đọc ghi qua HTTP |
| SSE-KMS + bucket key | Lộ đĩa, đồng thời kiểm soát được ai được giải mã |
| Versioning + noncurrent expiration | Xoá nhầm, ghi đè |
| Lifecycle (IA, expire, abort multipart) | Chi phí tăng âm thầm |
| Server access log vào bucket `logs` | Không truy vết được |

### 2.5 VPC không NAT

- NAT Gateway tốn khoảng 32 USD/tháng cộng phí theo GB. Với môi trường học, project tránh NAT:
  - Fargate chạy ở public subnet có public IP, nhưng security group chỉ cho ALB đi vào.
  - RDS, DMS, Redshift nằm ở private subnet.
  - S3 và DynamoDB đi qua **gateway endpoint** (miễn phí).
- Khi bật MWAA ở tuần 3, đặt `enable_nat = true` vì worker của MWAA cần ra internet.
- **Flow log** chỉ ghi traffic REJECT để tiết kiệm, nhưng vẫn đủ để debug security group.

### 2.6 Chi phí

- `default_tags` gắn `project`, `environment`, `week` cho mọi resource.
- Budget lọc theo tag `project` (nhớ **kích hoạt cost allocation tag** `project` trong Billing console).
- Cảnh báo 50% và 80% theo chi phí thực tế, 100% theo dự báo.

## 3. Đọc code

| File | Câu hỏi định hướng |
|---|---|
| [infra/bootstrap/main.tf](../infra/bootstrap/main.tf) | Vì sao bucket state có lifecycle cho noncurrent version? |
| [modules/security/main.tf](../infra/modules/security/main.tf) | Statement nào cho phép CloudWatch Logs dùng key? Điều kiện để làm gì? |
| [modules/data_lake/main.tf](../infra/modules/data_lake/main.tf) | Vì sao bucket `logs` dùng AES256 chứ không phải KMS? ELB service account dùng làm gì? |
| [modules/network/main.tf](../infra/modules/network/main.tf) | `cidrsubnet(var.cidr, 4, i)` sinh ra những dải nào? |
| [modules/alerts/main.tf](../infra/modules/alerts/main.tf) | Ai được publish vào topic? |
| [stack/main.tf](../infra/stack/main.tf), [stack/outputs.tf](../infra/stack/outputs.tf) | Output nào sẽ được tuần 2–4 sử dụng? |

## 4. Thực hành

### 4.1 Xác thực và kiểm tra tĩnh

```bash
aws sts get-caller-identity
make tf-validate WEEK=1
terraform fmt -check -recursive .
```

### 4.2 Plan bootstrap (chỉ đọc)

```bash
terraform -chdir=week-1-source-ingestion/infra/bootstrap init
terraform -chdir=week-1-source-ingestion/infra/bootstrap plan
```

Mong đợi: `Plan: 9 to add`. Chỉ `apply` khi bạn đã quyết định triển khai lên AWS; chi phí của bootstrap gần như bằng 0 (KMS khoảng 1 USD/tháng).

### 4.3 Plan stack tuần 1 khi chưa có state bucket

Tạo override backend local (file này đã nằm trong `.gitignore`):

```bash
cat > week-1-source-ingestion/infra/stack/backend_override.tf <<'EOF'
terraform {
  backend "local" {}
}
EOF
terraform -chdir=week-1-source-ingestion/infra/stack init -reconfigure
terraform -chdir=week-1-source-ingestion/infra/stack plan -var-file=dev.tfvars \
  -var image_tag=dev -var alert_email=you@example.com -var github_repo=you/de-learning
```

Mong đợi: khoảng 117 resource được tạo mới. Đọc lướt plan và tìm `aws_s3_bucket_policy`, `aws_kms_key`, `aws_budgets_budget`. Xoá `backend_override.tf` khi chuyển sang dùng S3 backend thật:

```bash
make tf-init WEEK=1 STATE_BUCKET=ecom-dp-tfstate-<account_id>
```

### 4.4 Lint và quét bảo mật

```bash
docker run --rm -v "$PWD:/src" -w /src ghcr.io/terraform-linters/tflint:v0.55.0 --recursive --config /src/.tflint.hcl
docker run --rm -v "$PWD:/src" bridgecrew/checkov:3 -d /src/week-1-source-ingestion/infra --quiet --compact
```

Đọc các finding của checkov. Finding nào là thật? Finding nào là đánh đổi có chủ đích (ví dụ ALB chỉ có HTTP vì CloudFront đứng trước)?

## 5. Lab tự làm

**Lab 5.1: Lifecycle cho landing.**
- Dữ liệu DMS ở `landing/dms/` sau 30 ngày chuyển sang `GLACIER_IR`, sau 365 ngày thì xoá.
- Sửa `modules/data_lake`, chạy `plan` và đọc diff: chỉ `aws_s3_bucket_lifecycle_configuration.this["landing"]` thay đổi (`~ update in-place`).

**Lab 5.2: Bắt buộc mã hoá khi upload.**
- Thêm statement vào policy của bucket `lakehouse` để từ chối `PutObject` nếu header `x-amz-server-side-encryption` khác `aws:kms`.
- Trả lời: vì sao với default encryption đã bật, nhiều nhóm vẫn thêm policy này?
- Kiểm tra bằng `plan`.

**Lab 5.3: Bảng chi phí.**
- Lập bảng ước tính chi phí theo giờ của từng resource trong plan tuần 1. Dùng [AWS Pricing Calculator](https://calculator.aws/), region ap-southeast-1.
- Xác định 3 thứ đắt nhất và cách tắt chúng khi không học.
- Lưu bảng vào ghi chú cá nhân của bạn; bạn sẽ dùng lại ở Ngày 6.

## 6. Tự kiểm tra

1. Vì sao không commit state vào git? Vì sao phải lock?
2. Tách stack theo tầng có giá gì? Destroy theo thứ tự nào?
3. Bucket key giảm chi phí bằng cách nào?
4. Không có NAT thì task Fargate trong private subnet có kéo được image từ ECR không? Cần những endpoint nào?
5. Budget có chặn được chi tiêu không?

## 7. Hoàn thành khi

- [ ] `make tf-validate WEEK=1` thành công; plan tuần 1 chạy được trên tài khoản của bạn.
- [ ] Đã đọc kết quả checkov và phân loại finding.
- [ ] Lab 5.1 và 5.2 có diff `plan` như mong đợi; có bảng chi phí (Lab 5.3).

## Đọc thêm

- [Terraform S3 backend](https://developer.hashicorp.com/terraform/language/backend/s3)
- [AWS: Security best practices for Amazon S3](https://docs.aws.amazon.com/AmazonS3/latest/userguide/security-best-practices.html)
- [AWS KMS best practices](https://docs.aws.amazon.com/kms/latest/developerguide/best-practices.html)
- [AWS Well-Architected: Cost Optimization](https://docs.aws.amazon.com/wellarchitected/latest/cost-optimization-pillar/welcome.html)
