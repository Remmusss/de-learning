# Ngày 6: Capstone, diễn tập sự cố, chi phí và dọn dẹp

**Kết quả cuối ngày:** bạn đã tự gây và tự khắc phục 6 loại sự cố phổ biến nhất của một nền tảng dữ liệu, mỗi loại có một runbook. Bạn có báo cáo chi phí và đã dọn sạch tài nguyên AWS.

## 1. Mục tiêu

- Vận hành theo kịch bản: phát hiện → giảm thiểu → khắc phục → hậu kiểm.
- Đo MTTD (thời gian phát hiện) và MTTR (thời gian khắc phục) cho từng sự cố.
- Viết runbook ngắn gọn, làm theo được ngay lúc 2 giờ sáng.
- Tổng kết: kiến trúc, quyết định thiết kế, những gì sẽ làm khác đi ở production.

## 2. Quy trình cho mỗi bài diễn tập

1. Ghi thời điểm bắt đầu gây lỗi.
2. Phát hiện qua dashboard hoặc alert, **không** dựa vào việc bạn đã biết mình vừa làm gì. Ghi lại MTTD.
3. Khắc phục, rồi kiểm chứng bằng số liệu (đối soát, lag về 0, dbt build xanh). Ghi lại MTTR.
4. Viết runbook vào ghi chú: triệu chứng, nguyên nhân có thể, lệnh chẩn đoán, các bước khắc phục, cách phòng ngừa.

Chuẩn bị:

```bash
make up WEEK=4
make flink-jobs WEEK=2
ECOM_SIM_DURATION_S=3600 make simulate
```

Để simulator chạy nền suốt buổi học.

## 3. Sáu bài diễn tập

### Drill 1: Broker Kafka chết

```bash
docker stop ecom-dp-kafka-1
```

Quan sát:
- shop-api vẫn nhận đơn (producer buffer), nhưng event chưa gửi được.
- Flink job chuyển sang RESTARTING.
- Grafana mất metric của Kafka.

Khôi phục bằng `docker start ecom-dp-kafka-1`, rồi kiểm tra:
- Message được gửi bù (`kafka-get-offsets`).
- Flink tự hồi phục từ checkpoint.
- Không có phút nào trong `serving.kpi_1m` bị đếm đôi.

Câu hỏi cho runbook: nếu broker chết lâu hơn `message.timeout.ms` của producer (mặc định 5 phút) thì sao?

### Drill 2: Replay dữ liệu bằng reset offset

Tình huống: phát hiện bug trong `kpi_job`, cần tính lại KPI 2 giờ qua.
1. Cancel job `kpi_1m`.
2. Reset offset của group về 2 giờ trước:
   ```bash
   docker exec ecom-dp-kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
     --group flink-kpi-1m --topic shop.clickstream.v1 --reset-offsets --to-datetime <ISO-2h> --execute
   ```
3. Submit lại job.

Kiểm chứng: các window cũ được tính lại; nhờ sink upsert theo `window_start` nên không sinh dòng trùng.

### Drill 3: Backfill sau khi API ngoài sập

Tình huống: API tỷ giá lỗi 3 ngày. Pause DAG `ingest_fx`, đánh dấu fail 3 run gần nhất, unpause, rồi backfill:

```bash
docker exec ecom-dp-airflow-1 airflow backfill create --dag-id ingest_fx --from-date <d-3> --to-date <d> --reprocess-behavior failed
```

Kiểm chứng: `bronze.fx_rates` đủ ngày, không trùng; `dbt_marts` tự chạy lại theo asset `FX_RATES`; `revenue_usd` của các ngày đó thay đổi đúng.

### Drill 4: Ghi sai bảng silver, rollback Iceberg

```sql
-- Trino
UPDATE silver.products SET price_usd = price_usd * 100;
```

Phát hiện: `dbt build` hoặc thống kê bất thường (giá trung bình tăng gấp 100). Khôi phục bằng `rollback_to_snapshot` (xem tuần 3 ngày 4), sau đó chạy `make dbt-build`. Ghi lại MTTR.

### Drill 5: Thay đổi schema gây vỡ

Một developer thêm trường bắt buộc vào `ClickEvent` mà không thêm default trong Avro.
- Kết quả mong đợi: `make schemas` bị registry từ chối (không tương thích). Nếu vẫn deploy shop-api với schema mới chưa đăng ký, mọi event đi vào DLQ.
- Phát hiện: alert `ClickstreamDeadLetters`.
- Khắc phục: thêm default, đăng ký schema, rồi replay DLQ (viết script đọc DLQ và POST lại `/events`).

### Drill 6: Replication slot giữ WAL

```bash
curl -s -X PUT localhost:8083/connectors/shop-cdc/pause
```

Để simulator chạy 30 phút, rồi theo dõi:

```sql
SELECT slot_name, active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) FROM pg_replication_slots;
```

Khắc phục: resume connector và kiểm tra lag về 0. Thảo luận cho runbook:
- Khi nào nên xoá slot?
- Xoá slot thì Debezium cần snapshot lại thế nào?
- Trên RDS, alarm `rds-replication-slot-lag` (tuần 4, observability) bắt được sự cố này.

## 4. Chi phí và dọn dẹp AWS

Nếu đã apply:

```bash
aws ce get-cost-and-usage --time-period Start=<đầu tháng>,End=<hôm nay> --granularity DAILY \
  --metrics UnblendedCost --filter '{"Tags":{"Key":"project","Values":["ecom-dp"]}}'
make tf-destroy WEEK=4
make tf-destroy WEEK=3
make tf-destroy WEEK=2
make tf-destroy WEEK=1 IMAGE_TAG=<tag>
aws resourcegroupstaggingapi get-resources --tag-filters Key=project,Values=ecom-dp --query 'ResourceTagMappingList[].ResourceARN'
```

Lệnh cuối phải trả về danh sách rỗng, hoặc chỉ còn tài nguyên đang chờ xoá (KMS key có deletion window 7 ngày). Bucket state của bootstrap giữ lại nếu bạn định học tiếp.

## 5. Bài tổng kết (capstone)

Viết một tài liệu thiết kế 2–3 trang (trong ghi chú cá nhân) như khi trình bày với team, gồm:
1. Sơ đồ kiến trúc local và AWS, và luồng dữ liệu của một đơn hàng từ lúc bấm "đặt hàng" tới khi xuất hiện trong gợi ý sản phẩm.
2. Năm quyết định thiết kế quan trọng nhất, mỗi quyết định có lựa chọn thay thế và lý do. Gợi ý: CDC bằng log, Iceberg + WAP, SCD2 từ CDC, asset scheduling, không dùng NAT.
3. Bảng SLO và alert.
4. Những gì sẽ đổi khi đưa lên production thật:
   - Multi-AZ
   - MSK với 3 broker
   - Domain kèm ACM
   - WAF
   - Secret write-only
   - Backup và DR
   - Chi phí ước tính
5. Sáu runbook đã viết trong buổi diễn tập.

## 6. Tự kiểm tra cuối khoá

1. Vẽ lại kiến trúc mà không nhìn tài liệu.
2. Giải thích exactly-once trong project tồn tại ở đoạn nào, và ở đoạn nào chỉ có at-least-once kèm idempotency.
3. Một bảng mart bị sai số liệu. Liệt kê các bước điều tra theo thứ tự.
4. Chi phí AWS tăng gấp đôi trong một tuần. Bạn kiểm tra những gì?
5. Nếu phải bỏ một công nghệ để đơn giản hoá kiến trúc, bạn bỏ cái nào?

## 7. Hoàn thành khoá học khi

- [ ] 6 drill có MTTD/MTTR và runbook.
- [ ] Tài nguyên AWS đã dọn; có báo cáo chi phí.
- [ ] Có tài liệu thiết kế capstone.
- [ ] Đối chiếu lại bảng chủ đề trong [README gốc](../../README.md): mỗi dòng bạn đều đã làm tay ít nhất một lần.
