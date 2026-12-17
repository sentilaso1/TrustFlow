# TrustFlow — Kế hoạch thực hiện

> Mục tiêu: pipeline batch contract-driven trên AWS cho dữ liệu NYC TLC 2024 (`github.com/sentilaso1/trustflow`).

## 1. Mục tiêu bắt buộc (phải làm được và chứng minh được)

| # | Mục tiêu | Bằng chứng cần có trong repo |
|---|---|---|
| C1 | NYC TLC **yellow + HVFHV**, **~270M rows cho 2024** | Script đếm rows / bảng reconciliation có tổng số |
| C2 | File tháng vào S3 → **Lambda check** → **Glue ETL (PySpark)** validate → **Parquet partition theo ngày** → **Redshift Serverless**; **Airflow** điều phối | Terraform + code Lambda + Glue job + DAG + ảnh chụp |
| C3 | **Star schema** bằng dbt: **incremental facts**, **1 dimension SCD Type 2**, schema & relationship tests | `dbt/models/marts`, `dbt/snapshots`, `dbt test` pass |
| C4 | **Idempotent** load; **backfill cả năm < 2 giờ, không duplicate** | Log thời gian backfill + test chạy lại 2 lần vẫn cùng số rows |
| C5 | **Một data contract** sinh ra: validation, **sensitivity labels**, **data dictionary** | `contract/` + `docs/governance/DATA_DICTIONARY.md` + CI `--check` |
| C6 | Row bị reject → **quarantine S3 kèm rule vi phạm**; mỗi run kiểm tra **accepted + rejected = input** | Zone `quarantine/` + bảng `run_reconciliation` |
| C7 | **Quality report mỗi run** vào **Glue Data Catalog**, query bằng **Athena** | Bảng `dq_reports` + ảnh query Athena |
| C8 | **CloudWatch alarms** + **Grafana dashboard** (accept rate, run time) | Terraform alarms + dashboard JSON + ảnh |
| C9 | **Terraform** toàn bộ AWS (remote state, locking, **GitHub OIDC keyless**) | `infra/terraform/{bootstrap,main}` + workflow |
| C10 | CI gates: **lint, PySpark unit tests, loader smoke test, DAG integrity**; **ADRs** | `.github/workflows/ci.yml` + `docs/adr/` |

## 2. Kiến trúc mục tiêu

```
TLC CloudFront (parquet tháng)
      │  ingest task (Airflow) — tải file, upload
      ▼
s3://<lake>/landing/service=yellow|fhvhv/year=YYYY/month=MM/*.parquet
      │  S3 ObjectCreated event
      ▼
Lambda "landing-check"  — kiểm tra tên file, kích thước, schema footer Parquet, ghi manifest
      │  (manifest JSON: input_rows, checksum, status) → s3://<lake>/manifests/...
      ▼
Airflow DAG `trustflow_monthly` (sensor chờ manifest OK)
      │  GlueJobOperator
      ▼
Glue ETL (PySpark) — áp dụng data contract
   ├─ accepted → s3://<lake>/curated/service=…/pickup_date=YYYY-MM-DD/  (Parquet)
   ├─ rejected → s3://<lake>/quarantine/…  (+ cột rejection_rule)
   └─ dq report → s3://<lake>/quality/run_id=…/  (Glue Catalog table → Athena)
      │  reconciliation: input = accepted + rejected, sai → fail task
      ▼
Redshift Serverless — COPY từ curated vào staging (delete-insert theo partition = idempotent)
      │
      ▼
dbt (dbt-redshift): stg_* → dim_zone (SCD2 qua snapshot), dim_date, dim_vendor/dim_hvfhs_company,
                     dim_payment_type, dim_rate_code → fct_trips (incremental, merge theo trip_key)
      │
      ▼
Observability: CloudWatch metrics/alarms (Glue fail, Lambda error, accept_rate < ngưỡng)
               + Grafana (CloudWatch datasource) dashboard accept rate & run time
```

Quyết định nên ghi thành ADR ngay từ đầu:
1. Một data contract khai báo (YAML/Python) là nguồn duy nhất cho validation + labels + dictionary.
2. Quarantine thay vì drop/fail.
3. Idempotency: overwrite theo partition ở S3 + delete-insert theo `(service, month)` ở Redshift + merge key ở dbt.
4. Airflow chạy **local Docker** (không dùng MWAA — quá đắt cho project cá nhân).
5. Redshift Serverless base capacity nhỏ nhất (8 RPU) + chỉ bật khi chạy.
6. Control plane (Terraform/CI) tách biệt data plane (Airflow).
7. SCD2 dùng `dbt snapshot` trên taxi zone lookup (version hoá file lookup).

## 3. Cấu trúc repo đề xuất

```
trustflow/
├── contract/                 # trip_contract.py (rules + sensitivity) + generator data dictionary
├── lambda/landing_check/     # handler.py + tests
├── glue/                     # trustflow_validate.py (Glue job), lib dùng chung với contract
├── dags/                     # trustflow_monthly.py, trustflow_backfill.py
├── dbt/                      # dbt-redshift: staging, marts, snapshots, seeds (zone lookup versions)
├── infra/
│   ├── terraform/bootstrap/  # state bucket + lock + GitHub OIDC role
│   ├── terraform/            # s3, iam, lambda, glue, redshift serverless, athena, cloudwatch
│   ├── docker-compose.yml    # Airflow local + Grafana
│   └── grafana/
├── scripts/                  # reconcile.py, backfill timing, row counts
├── tests/                    # pytest: contract, transform (local Spark), lambda, DAG integrity, loader smoke
├── docs/adr/  docs/governance/
├── .github/workflows/        # ci.yml, terraform.yml, gitleaks.yml
├── Makefile  pyproject.toml  README.md  CLAUDE.md
```

## 4. Lộ trình theo giai đoạn

Nguyên tắc: **làm local trước, lên cloud sau** để giữ chi phí thấp. Mỗi giai đoạn kết thúc bằng commit + test xanh.

### Giai đoạn 0 — Môi trường (½ ngày)
- Cài Python 3.12, Terraform, AWS CLI v2, (Java 21 + Docker + gh đã có).
- Tạo venv, `pyproject.toml` (ruff), `requirements-dev.txt` (pyspark 3.5, pytest, boto3, moto, pyarrow).
- Repo GitHub `sentilaso1/trustflow`, `.gitignore`, pre-commit + gitleaks.
- **AWS Budget alarm** (ví dụ $20/tháng) trước khi tạo bất kỳ resource nào.

### Giai đoạn 1 — Data contract + transform local (2–3 ngày)
- Khảo sát schema yellow & fhvhv 2024 (tải 1 tháng mỗi loại).
- Viết `contract/trip_contract.py`: rules (not null, range fare/distance, pickup < dropoff, trong tháng file, zone id hợp lệ, …), `rejection_rule` theo thứ tự ưu tiên, sensitivity label từng cột.
- Generator `DATA_DICTIONARY.md` + chế độ `--check` cho CI.
- PySpark `validate()` → accepted / rejected (+rule) / dq_report; reconciliation `in = acc + rej`.
- Unit tests bằng local SparkSession.

### Giai đoạn 2 — Terraform nền tảng (1–2 ngày)
- `bootstrap/`: state bucket + DynamoDB lock + GitHub OIDC deployer role.
- Main: data lake bucket (zones + lifecycle), IAM least privilege, Glue database + crawler/tables, Athena workgroup.

### Giai đoạn 3 — Ingest + Lambda check (1–2 ngày)
- Task tải file tháng từ TLC → `landing/`.
- Lambda `landing_check` (S3 event): validate tên/size/schema Parquet, ghi manifest. Test bằng moto.
- Terraform: Lambda + S3 notification + CloudWatch log group.

### Giai đoạn 4 — Glue ETL (2 ngày)
- Đóng gói contract thành wheel/zip `--extra-py-files` cho Glue 4.0/5.0.
- Job ghi `curated/` partition theo `pickup_date` (dynamic partition overwrite = idempotent), `quarantine/`, `quality/`.
- Đăng ký bảng quality trong Glue Catalog → query Athena.

### Giai đoạn 5 — Redshift Serverless + loader (1–2 ngày)
- Terraform namespace + workgroup (8 RPU), IAM role cho COPY.
- Loader: `COPY ... FORMAT PARQUET` vào staging, delete-insert theo `(service, year_month)` trong 1 transaction.
- Smoke test loader (CI): Postgres container thay Redshift cho phần SQL chung, hoặc test logic SQL generation.

### Giai đoạn 6 — dbt star schema (2–3 ngày)
- Sources, staging, `dim_date`, `dim_zone` (snapshot SCD2), các dim nhỏ, `fct_trips` incremental (`unique_key` = surrogate trip key).
- Tests: `unique`, `not_null`, `relationships`, `accepted_values`; `dbt docs`.

### Giai đoạn 7 — Airflow orchestration (1–2 ngày)
- Docker compose Airflow local.
- DAG `trustflow_monthly`: ingest → wait manifest → Glue → reconcile → load Redshift → dbt build → publish metrics.
- DAG `trustflow_backfill` (12 tháng × 2 service, max_active_runs) + đo thời gian (mục tiêu < 2h).

### Giai đoạn 8 — Observability (1 ngày)
- Publish custom metrics CloudWatch (accept_rate, rows, duration) từ Glue/Airflow.
- Alarms: Glue job failed, Lambda errors, accept_rate thấp → SNS email.
- Grafana (CloudWatch datasource) dashboard provisioned bằng JSON.

### Giai đoạn 9 — CI/CD + tài liệu (1–2 ngày)
- `ci.yml`: ruff, contract `--check`, pytest PySpark, Lambda tests, loader smoke, DAG integrity.
- `terraform.yml`: plan trên PR, apply thủ công qua OIDC + environment approval.
- README (sơ đồ, ảnh chụp, số liệu thực: tổng rows, accept rate, thời gian backfill), ADRs, CLAUDE.md.

### Giai đoạn 10 — Chạy thật & thu số liệu (½–1 ngày)
- Backfill 2024 đầy đủ, ghi lại: tổng input rows (~270M), accepted/rejected, thời gian, chi phí.
- Chạy lại backfill lần 2 → chứng minh không duplicate.
- Tắt/destroy Redshift workgroup khi xong để không tốn tiền.

**Tổng ước tính: ~3–4 tuần làm buổi tối/cuối tuần.**

## 5. Chi phí & rủi ro

| Rủi ro | Giảm thiểu |
|---|---|
| Redshift Serverless tính theo RPU-giờ | Dùng free trial credit nếu còn; base 8 RPU; chỉ chạy khi backfill; `terraform destroy` workgroup khi không dùng |
| Glue DPU-giờ với ~270M rows | Test local trước; dùng G.1X, số worker nhỏ, job bookmark tắt (tự quản idempotency) |
| HVFHV rất lớn (~20M rows/tháng) | Partition theo ngày, xử lý theo tháng, coalesce hợp lý |
| Schema TLC thay đổi giữa các tháng | Lambda check + contract cast kiểu rõ ràng; ghi vào dq report |
| Lộ credentials | OIDC cho CI, gitleaks, `.env` gitignored, không key trong code |

## 7. Tiến độ

| Giai đoạn | Trạng thái |
|---|---|
| 0 — Môi trường | Xong |
| 1 — Data contract + transform local | Xong — đã chạy trên dữ liệu thật 2024-01 (`docs/samples/`) |
| 2 — Terraform nền tảng | Xong — bootstrap (budget, state, OIDC) + lake, Glue Catalog, Athena đã apply; Athena query `dq_reports` OK |
| 3 — Ingest + Lambda landing check | Xong — Lambda chạy thật: yellow 2024-01 → manifest ACCEPTED, 2.964.624 dòng |
| 4 — Glue ETL job | Xong — chạy thật trên Glue (Standard, 2×G.1X): yellow 2024-01, 126s, ~$0.03; curated 31 partition ngày, reconcile khớp |
| 5 — Warehouse loader | Code xong — Postgres local: yellow 2024-01 load 2.926.133 dòng, chạy lại không trùng; Redshift (Data API) + Terraform có sẵn nhưng TẮT, chưa chạy thật |
| 6 — dbt star schema | Xong (Postgres local) — 144/144 PASS. 2 fact (fct_trips incremental 2.926.133 dòng yellow 2024-01; fct_base_monthly_activity 60.881 dòng 2015–2026). dim_base SCD2 lịch sử THẬT: 1.129 base, 21 base đổi tên/DBA (2019–2020). dim_zone SCD2 (bảng zone TLC không đổi — chứng minh bằng unit test) |
| 7 — Airflow 3.4.1 | Xong (local) — trustflow_monthly chạy thật yellow 2024-01 end-to-end trong 192s (ingest→landing check→Spark→Postgres→dbt→reconcile→run_summary); 3 DAG import sạch; đường AWS (Glue deferrable, Redshift Data API) chưa chạy thật |
| 8 — Observability | Xong local: Grafana 2 dashboard (Data Quality, Pipeline Ops) với dữ liệu thật, ops.* tự ghi sau mỗi run, Airflow StatsD→Prometheus. AWS: 8 metric + 6 alarm + EventBridge Glue-failed + dashboard CloudWatch (đã apply; alarm chờ dữ liệu từ lần chạy Glue tiếp theo) |
| 9 — Tài liệu & CI/CD | Xong: README với số liệu đo thật, docs/architecture.md, 10 ADR, dbt docs trên GitHub Pages (https://sentilaso1.github.io/TrustFlow/). Deploy OIDC: biến repo + environment `production` (cần duyệt) đã cấu hình; `terraform plan` qua OIDC chạy thật trên PR #1 — "No changes" |
| 10 — Chạy thật cả năm | Xong 2026-12-17: 280,640,168 dòng vào, 279,863,249 hợp lệ (99.72%), 776,919 cách ly; Glue + Redshift Serverless + dbt mất 31 phút thời gian pipeline (20m45s Glue+load, 8m03s dbt, 2m17s đối soát); đối soát S3 = Athena = Redshift = fct_trips, 0 trip_key trùng; Redshift đã xoá. Chi phí dự án khoảng $8 (có ~$2.2 lãng phí do DELETE lỗi). |
| 9–10 | Chưa làm |

Ghi chú chi phí: Redshift Serverless và Glue job chỉ tạo khi chạy thật rồi `destroy`; dbt phát triển trên Postgres local.

## 8. Kế hoạch tiếp theo

### 8.1 Hoàn thiện TrustFlow (ngắn, gần như miễn phí)

| Việc | Vì sao | Chi phí |
|---|---|---|
| Task Glue trong Airflow tự dừng job trên AWS khi task lỗi (`stop_job_run_on_kill`, dọn job mồ côi khi trigger lỗi) | Tránh lặp lại sự cố job Glue mồ côi ngày 2026-12-17 | $0 |
| Dọn S3: xoá `landing/` (tải lại được), cân nhắc giữ `curated/` để demo Athena | S3 là khoản tốn tiền duy nhất còn lại (~$0.47/tháng) | tiết kiệm |
| Sửa CV: "~270M" → "~280M"; ghi "full-year backfill in 31 min" | Khớp số đo thật | $0 |
| Bài viết kỹ thuật (blog/LinkedIn): 3 bài học từ lần chạy thật (`RAW` reserved word, Fernet key, DELETE join explosion + EXPLAIN) | Câu chuyện phỏng vấn có số liệu | $0 |

### 8.2 Chuyển sang mảng tài chính: có, và TrustFlow là nền tốt

Những gì ngân hàng / fintech cần nhất ở data engineer, và TrustFlow đã chứng minh được:
đối soát (reconciliation) tuyệt đối từng dòng, audit trail (`load_audit`, quarantine có lý do), idempotency,
SCD2 / lịch sử, data contract + phân loại dữ liệu nhạy cảm, IaC + least-privilege IAM.

Khoảng trống cần bù cho mảng tài chính:

| Nhóm | Cần học / làm |
|---|---|
| Nghiệp vụ | Sổ cái kép (double-entry), vòng đời giao dịch/thanh toán, tỷ giá, đóng sổ cuối ngày/tháng, báo cáo tài chính (BCTC), khái niệm Basel/IFRS 9 ở mức hiểu |
| Mô hình dữ liệu | Số tiền dùng `DECIMAL` (không dùng float), lịch ngày làm việc + múi giờ, **bitemporal** (thời điểm hiệu lực vs thời điểm ghi nhận, xử lý restatement) |
| Kỹ thuật | Streaming (Kafka/Redpanda), CDC từ OLTP (Debezium), Spark Structured Streaming hoặc Flink, bảng Iceberg, lineage (OpenLineage), row-level security, mã hoá/tokenize PII |

### 8.3 Dự án thứ 2 đề xuất: "LedgerFlow" (tài chính, miễn phí là chính)

Mục tiêu: pipeline sổ cái + báo cáo tài chính có đối soát, chạy local bằng Docker, AWS chỉ khi cần demo.

| Nguồn dữ liệu (miễn phí) | Dùng để |
|---|---|
| SEC EDGAR Financial Statement Data Sets (số liệu XBRL theo quý) | Fact BCTC theo công ty/kỳ; kiểm tra `Tài sản = Nợ + Vốn chủ`; restatement → bitemporal |
| Tỷ giá tham chiếu ECB (CSV hằng ngày) / FRED | Quy đổi đa tiền tệ, dimension tỷ giá theo ngày |
| Giao dịch thanh toán **tổng hợp** (tự sinh, ghi rõ là synthetic) qua Postgres OLTP → CDC | Sổ cái kép, số dư cuối ngày, rule phát hiện bất thường |

Kiến trúc: Postgres (OLTP) → Debezium CDC → Redpanda → Spark Structured Streaming → Iceberg (MinIO local / S3)
→ dbt (sổ cái, số dư, BCTC) → kiểm tra: tổng Nợ = tổng Có mỗi bút toán, số dư khớp sau mỗi lần đóng sổ,
dữ liệu trễ (late events) được xử lý idempotent. Tái dùng từ TrustFlow: data contract, quarantine, reconciliation,
Terraform + OIDC, CI.

Lộ trình gợi ý (mỗi mốc khoảng 1–2 tuần):
1. Mô hình sổ cái kép + sinh dữ liệu synthetic + data contract tài chính (DECIMAL, ISO 4217, ngày làm việc).
2. CDC + streaming vào Iceberg, đảm bảo exactly-once / idempotent.
3. dbt: số dư, đóng sổ, đa tiền tệ; test đối soát.
4. EDGAR + bitemporal cho restatement; mart BCTC.
5. Quan sát + bảo mật: lineage, row-level security, PII tokenization; ADR + README có số đo thật.
