# ADR 0007: On-Demand Redshift Serverless via Data API Paired with PostgreSQL Dev/CI Parity

- **Status:** Accepted
- **Date:** 2026-12-16

## Context

Provisioning a cloud analytical warehouse for development, automated CI tests, and batch runs presents two risks:

1. **Idle & runaway cloud spend**: Provisioned Redshift clusters charge hourly 24/7, and even Redshift Serverless bills RPU-seconds whenever queries run (and can autoscale aggressively on unguarded queries). Running CI pull-request suites against a live cloud warehouse adds both cost and credential exposure.
2. **Network & credential surface**: Connecting to Redshift over standard TCP port `5439` from outside a VPC requires either `publicly_accessible = true` with IP allowlists and stored database admin passwords (which end up in `.env` files and Terraform state), or a VPN / bastion / NAT setup with persistent hourly charges.

## Decision

Adopt a dual-backend warehouse architecture sharing one contract-generated SQL schema ([loader/schema.py](../../loader/schema.py)) and one portable dbt project ([dbt/](../../dbt/dbt_project.yml)):

1. **PostgreSQL 16 for Local Development & CI (`PostgresBackend`)**: Run day-to-day development, Airflow local runs, and GitHub Actions CI (`loader-smoke` and `dbt-postgres`) against containerized PostgreSQL 16 using `psycopg` v3 `COPY ... FROM STDIN` over `pyarrow.dataset` batches, executing the exact same temp-table -> `DELETE` -> `INSERT` -> count-assertion -> `raw.load_audit` lifecycle.
2. **Redshift Serverless Gated On Demand (`enable_redshift = false`)**: Keep all Redshift Serverless resources ([infra/terraform/redshift.tf](../../infra/terraform/redshift.tf)) off by default so routine `terraform apply` runs incur **$0** warehouse cost; enable (`-var enable_redshift=true`) only for cloud load runs and tear down (`-var enable_redshift=false`) immediately afterward.
3. **Redshift Data API Only — Zero Passwords, Zero Inbound Ports**: Omit `admin_username` and `admin_user_password` on `aws_redshiftserverless_namespace`, set `publicly_accessible = false` on the workgroup, and attach a security group with **no inbound rules**. Authenticate exclusively via IAM (`redshift-serverless:GetCredentials`) using `redshift-data:BatchExecuteStatement` over HTTPS (`RedshiftDataApiBackend` in [loader/load.py](../../loader/load.py)), plus a read-only `trustflow-redshift-copy` IAM role scoped to `curated/*` and `reference/*`.
4. **Hard Compute & Daily Budget Ceilings**: Pin `base_capacity = 8` RPUs, cap autoscaling at `max_capacity = 8` RPUs (`var.redshift_max_rpu = 8`), and attach an `aws_redshiftserverless_usage_limit` of `4` RPU-hours/day (`var.redshift_daily_rpu_hours_limit = 4`) with `breach_action = "deactivate"`.

## Consequences

### Positive

- Zero warehouse spend during development, CI runs, and idle periods, plus automatic compute deactivation if daily usage ever hits `4` RPU-hours.
- No database admin password exists anywhere—not in code, not in GitHub Secrets, and not in `terraform.tfstate`—and the warehouse exposes zero inbound network ports.
- `loader/` needs no compiled Redshift JDBC/ODBC driver; `boto3`'s standard HTTPS `redshift-data` client handles statement execution and polling.
- Portable dbt macros (`dbt.type_string()`, `dbt.hash()`, `dbt.concat()`, portable `dim_date` arithmetic) allow all **144** dbt nodes to be verified continuously on PostgreSQL in CI.

### Negative

- The Redshift Data API is asynchronous (submit `BatchExecuteStatement`, then poll `DescribeStatement`) and auto-commits at the end of a batch; therefore, if post-batch row counts ever mismatch `expected_rows`, `RedshiftDataApiBackend` must issue a compensating cleanup batch (`redshift_compensating_batch_sql`) rather than an interactive TCP `ROLLBACK`.
- Subtle SQL dialect differences between PostgreSQL and Redshift require avoiding Postgres-only syntax in `dbt/models/` and validating Redshift-specific physical tuning (`dist='trip_key'`, `sort=['service', 'pickup_date']`) during the live Redshift run (**pending**).

## Alternatives Considered

- **Always-on Redshift Serverless or Provisioned `dc2.large` / `ra3`**: Rejected due to ongoing storage/compute charges while idle.
- **Direct `psycopg2` / `redshift_connector` TCP connection on port `5439`**: Rejected because reaching a private VPC workgroup from local Airflow or GitHub Actions would require either making the endpoint public with a stored password or paying for a bastion/NAT network path.
- **Athena-only (`dbt-athena`) without a data warehouse**: Rejected because transactional `DELETE + INSERT` warehouse loads, `raw.load_audit` ACID guarantees, and Redshift columnar `DISTKEY`/`SORTKEY` star-schema query patterns are core platform requirements.

## Evidence

- Shared DDL & dual-backend loader: [loader/schema.py](../../loader/schema.py), [loader/load.py](../../loader/load.py).
- Hardened on-demand Redshift Terraform module: [infra/terraform/redshift.tf](../../infra/terraform/redshift.tf), [infra/terraform/variables.tf](../../infra/terraform/variables.tf), [infra/terraform/README.md](../../infra/terraform/README.md).
- CI verification on isolated PostgreSQL 16 service containers: [.github/workflows/ci.yml](../../.github/workflows/ci.yml) (`loader-smoke`, `dbt-postgres`).
- Measured on PostgreSQL 16: `yellow` `2024-01` (`2,926,133` curated rows) loaded in **52–61 s** (`88.6 s` inside full Docker Airflow concurrency), rerun replaced the month with zero duplicates, mismatch triggered rollback + `FAILED` audit row, and all **144** dbt nodes passed. Live Redshift Serverless load execution is **pending** (scheduled with the full-year cloud run).
- Measured on Redshift Serverless (8 RPU, run of 2026-12-17): Data API loads of all 24 service-months of 2024 (`279,863,249` rows), one `dbt build --target redshift` over the full year (144 nodes) in **8 min 3 s**, and reconciliation of every service-month (`raw.load_audit` = `marts.fct_trips`, 0 duplicate `trip_key`) in **2 min 17 s**; the workgroup was destroyed afterwards.
- What the live run exposed, and the fixes: `RAW` is a reserved word in Redshift, so the schema is always written as the quoted identifier `"raw"` ([loader/schema.py](../../loader/schema.py)); and dbt-redshift 1.9's `delete+insert` renders `DELETE ... AS alias`, which Redshift rejects. The override in [dbt/macros/redshift_delete_insert.sql](../../dbt/macros/redshift_delete_insert.sql) keeps the distinct-key `IN` delete. A first `DELETE ... USING` version joined on the non-unique month key, ran 44 minutes before being stopped, and is why heavy warehouse SQL is now checked with `EXPLAIN` first.
- dbt reaches the workgroup on port 5439 only during the run: `redshift_publicly_accessible = true` with `redshift_allowed_cidrs` set to one `/32`, IAM authentication, no password.
