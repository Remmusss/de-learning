# Ngày 1: Bức tranh data engineering và môi trường làm việc

**Kết quả cuối ngày:** stack tuần 1 chạy trên máy bạn. Bạn vẽ lại được kiến trúc của cả khoá học và chỉ ra mỗi thành phần thuộc giai đoạn nào trong vòng đời dữ liệu.

## 1. Mục tiêu

- Nắm vòng đời dữ liệu (data engineering lifecycle) và các "undercurrent" đi kèm.
- Phân biệt OLTP với OLAP, batch với streaming, ETL với ELT, Lambda với Kappa, data lake với warehouse với lakehouse.
- Hiểu kiến trúc medallion (bronze/silver/gold) mà project dùng.
- Dựng môi trường local, hiểu compose project, network, volume, healthcheck.

## 2. Lý thuyết

### 2.1 Vòng đời dữ liệu

Theo *Fundamentals of Data Engineering* (Reis & Housley), công việc của DE xoay quanh 5 giai đoạn:

| Giai đoạn | Câu hỏi cốt lõi | Trong project |
|---|---|---|
| Generation | Dữ liệu sinh ra ở đâu, ai sở hữu, thay đổi thế nào? | shop-api ghi vào Postgres; shop-web và simulator phát event |
| Ingestion | Kéo hay đẩy? Batch hay stream? Độ trễ bao nhiêu? Đảm bảo giao nhận gì? | Debezium CDC, Kafka/Kinesis, API tỷ giá |
| Storage | Định dạng nào, tổ chức ra sao, chi phí thế nào? | S3/RustFS + Iceberg, Postgres serving |
| Transformation | Làm sạch, chuẩn hoá, mô hình hoá ra sao? | Spark (silver), dbt (marts), Flink (real-time) |
| Serving | Ai dùng, dùng như thế nào? | Admin dashboard, API analytics, reverse ETL |

Các **undercurrent** đi xuyên suốt mọi giai đoạn: security, data management (governance, quality, lineage), DataOps (observability, CI/CD), kiến trúc, orchestration, software engineering. Tuần 4 tập trung vào nhóm này, nhưng ngay từ hôm nay bạn đã thấy chúng: KMS, healthcheck, test.

### 2.2 OLTP và OLAP

- **OLTP** (Postgres của shop): nhiều giao dịch nhỏ, ghi nhiều, chuẩn hoá 3NF, cần ACID và độ trễ mili-giây. Không chạy báo cáo nặng trên đây, vì nó tranh tài nguyên với khách hàng đang mua hàng.
- **OLAP** (Iceberg + Trino/Athena/Redshift): quét nhiều dòng nhưng ít cột, lưu dạng cột, phi chuẩn hoá (star schema), tối ưu cho aggregate.
- DE là cây cầu đưa dữ liệu từ OLTP sang OLAP mà **không làm hại** OLTP. Đó là lý do ta dùng CDC đọc WAL, thay vì `SELECT *` mỗi giờ.

### 2.3 Batch, streaming và các kiến trúc

- **Batch:** xử lý theo lô có ranh giới, ví dụ dbt chạy 30 phút một lần. Đơn giản, rẻ, dễ backfill.
- **Streaming:** xử lý từng event hoặc micro-batch liên tục, ví dụ Flink tính KPI mỗi phút. Độ trễ thấp, nhưng phải xử lý event trễ, trùng và state.
- **Lambda architecture:** một đường batch và một đường speed chạy song song, rồi hợp nhất kết quả. **Kappa:** mọi thứ là stream, batch chỉ là replay. Project này thực dụng: CDC và clickstream đi vào stream, còn tầng phân tích chạy batch trên Iceberg.
- **ETL và ELT:** với warehouse/lakehouse rẻ và mạnh, ta load dữ liệu thô trước (bronze) rồi mới transform trong engine (dbt). ETL vẫn có chỗ đứng khi phải che PII trước khi lưu, hoặc khi dữ liệu quá lớn.

### 2.4 Data lake, warehouse, lakehouse và medallion

- **Warehouse:** lưu trữ và compute gắn chặt, schema-on-write, ACID.
- **Data lake:** file trên object storage, rẻ, schema-on-read. Dễ biến thành "data swamp".
- **Lakehouse:** file trên object storage cộng thêm **table format** (Iceberg/Delta/Hudi), nên có ACID, schema evolution, time travel, và nhiều engine (Spark, Trino, Athena, Redshift) đọc được cùng một bảng.
- **Medallion:**
  - **bronze:** gần nguồn nhất, append-only, giữ nguyên để replay.
  - **silver:** đã làm sạch, khử trùng, có kiểu dữ liệu đúng, phản ánh trạng thái hiện tại.
  - **gold/marts:** mô hình nghiệp vụ, sẵn sàng phục vụ.

### 2.5 Môi trường local bằng Docker Compose

- **Compose project:** tên `ecom-dp`. Mọi container trong project chung một network, gọi nhau bằng tên service (`postgres:5432`). Từ máy host thì gọi qua `localhost:<port>`.
- **Volume** (`pg-data`, `kafka-data`, `s3-data`) giữ dữ liệu khi container bị tạo lại. `make nuke` xoá cả volume.
- **Healthcheck và `depends_on: condition`:** service chỉ khởi động khi phụ thuộc đã thực sự sẵn sàng, chứ không chỉ "đã chạy".
- **File compose cộng dồn:** `make up WEEK=n` ghép `week-1..n/docker/compose.yml` với `--project-directory .`, nên mọi đường dẫn tính từ gốc repo.
- **RustFS** thay cho MinIO (image MinIO đã bị gỡ khỏi Docker Hub) để có S3 API local. Code dùng chung cho S3 thật, chỉ khác endpoint.

## 3. Đọc code

| File | Đọc để trả lời |
|---|---|
| [docker/compose.yml](../docker/compose.yml) | Service nào là "init container" (chạy xong thì thoát)? Vì sao Postgres cần `wal_level=logical`? Kafka có mấy listener, mỗi listener dành cho ai? |
| [docker/postgres/init.sql](../docker/postgres/init.sql) | Vì sao tạo sẵn database `iceberg`, `airflow`, `marquez`? |
| [../.env.example](../../.env.example) | Biến nào dùng cho host, biến nào dùng trong container? |
| [../Makefile](../../Makefile) | `WEEK_DIRS` được tính thế nào? |

## 4. Thực hành

```bash
cp .env.example .env
make venv
make up WEEK=1
make ps WEEK=1
```

Mong đợi: `postgres`, `kafka`, `schema-registry`, `kafka-connect` ở trạng thái `healthy`; `s3-init`, `kafka-init`, `connect-init` đã `exited (0)`.

```bash
make seed schemas
curl -s localhost:8000/health
curl -s "localhost:8000/products?limit=2"
docker exec -it ecom-dp-postgres-1 psql -U shop -d shop -c "\dt"
```

Mở các giao diện:
- http://localhost:5173: đặt thử một đơn hàng.
- http://localhost:8088 (Kafka UI): topic `shop.clickstream.v1` có message không?
- http://localhost:9001 (RustFS, user `rustfsadmin` / `rustfsadmin123`): có 3 bucket `lakehouse`, `landing`, `checkpoints`.

Sinh traffic trong 2 phút:

```bash
ECOM_SIM_USERS=10 ECOM_SIM_DURATION_S=120 .venv/Scripts/python -m simulator.main
```

Trên Linux/macOS dùng `.venv/bin/python`. Dòng log cuối in ra `done {...}` với `errors: 0`.

## 5. Lab tự làm

**Lab 1.1: Bản đồ kiến trúc.**
- Vẽ (giấy, draw.io, hoặc Mermaid) kiến trúc cuối khoá trong [README gốc](../../README.md).
- Gắn mỗi thành phần với một giai đoạn của vòng đời dữ liệu.
- Với mỗi mũi tên, ghi rõ: batch hay stream, push hay pull, độ trễ dự kiến.

**Lab 1.2: Healthcheck cho Redis.** Service `redis` chưa có healthcheck.
- Thêm healthcheck dùng `redis-cli ping`.
- Cho `shop-api` phụ thuộc `redis` với `condition: service_healthy`.
- Kiểm tra:
  ```bash
  make up WEEK=1 && make ps WEEK=1 | grep redis
  ```
  Kết quả phải là `(healthy)`.

**Lab 1.3: Phá để hiểu.**
- Chạy `docker stop ecom-dp-kafka-1` rồi đặt hàng trên web. Đặt hàng có thành công không? Tracking event đi đâu?
- Đọc [sinks/kafka.py](../apps/shop-api/src/shop_api/sinks/kafka.py) để giải thích vì sao request không bị lỗi (gợi ý: producer có buffer bất đồng bộ).
- Bật Kafka lại và kiểm tra message có được gửi bù không.

## 6. Tự kiểm tra

1. Vì sao không chạy dashboard trực tiếp trên Postgres của shop?
2. Lakehouse giải quyết vấn đề gì của data lake thuần?
3. Bronze nên append-only hay upsert? Vì sao?
4. Khi nào bạn chọn ETL thay vì ELT?
5. `depends_on` không có `condition` thì đảm bảo được gì và không đảm bảo được gì?

## 7. Hoàn thành khi

- [ ] `make ps WEEK=1` đều healthy; đặt hàng được trên web.
- [ ] Simulator chạy với `errors: 0`.
- [ ] Đã có sơ đồ kiến trúc (Lab 1.1) và đã làm Lab 1.2.
- [ ] Trả lời được 5 câu tự kiểm tra.

## Đọc thêm

- Reis & Housley, *Fundamentals of Data Engineering*, chương 2–3.
- [Docker Compose: multiple files](https://docs.docker.com/compose/how-tos/multiple-compose-files/merge/)
- [Medallion architecture](https://www.databricks.com/glossary/medallion-architecture)
