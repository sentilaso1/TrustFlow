# CLAUDE.md — Engineering Reference

TrustFlow: contract-driven AWS pipeline for NYC TLC data. The plan and phases live in
[PLAN.md](PLAN.md) (Vietnamese) — read the relevant phase section only. Do not edit PLAN.md.

## Repo layout

```
contract/            data contract (rules + sensitivity) and data-dictionary generator
ingest/              monthly NYC TLC HTTP-to-S3 landing ingestion; fhv_bases.py = FHV base reference CSV to the lake
lambda/landing_check/ S3-event Lambda + tests
glue/                Glue PySpark job (shares the contract lib)
loader/              idempotent warehouse loader (Postgres COPY + Redshift Data API); --dataset trips|fhv_bases
dags/                Airflow 3.4.1 DAGs (trustflow_monthly, trustflow_reference, trustflow_backfill_2024) + trustflow_common/
dbt/                 dbt star schema (Postgres + Redshift; staging, SCD2 snapshot, incremental fct_trips; dim_base SCD2 in SQL + fct_base_monthly_activity from real base filings)
infra/terraform/     main config; bootstrap/ = state bucket, lock, GitHub OIDC role
infra/observability/ StatsD mapping, Prometheus config, and Grafana provisioning + dashboards
scripts/             reconcile, backfill, local job, and dbt fixture helpers
tests/               pytest (contract, transform, lambda, DAG integrity, loader)
docs/adr/            architecture decision records
docs/governance/     generated data dictionary
.github/workflows/   ci.yml, gitleaks.yml (terraform.yml later)
```

Commands: `make` (help), `make venv`, `make lint`, `make dictionary`, `make check`, `make test`, `make test-docker`, `make dbt-venv`, `make dbt-build`, `make airflow-up`, `make airflow-down`, `make airflow-logs`, `make obs-up`, `make obs-backfill`, `make run-month`, `make backfill-2024`, `make fmt`.

Local PySpark on Windows crashes the Python worker; run Spark tests with `make test-docker` (Linux + Java 17, same as CI).

## Working agreement

- Implementation is delegated to cheaper models (Sonnet/Haiku subagents or local Antigravity models).
  The main Opus session plans, reviews diffs and runs verification.
- Keep token usage low: targeted reads, no whole-file dumps of large files, briefs that point at files
  instead of pasting code.
- Never commit secrets (.env, keys, tfstate). gitleaks runs in pre-commit and CI.
- AWS cost guardrails: create the budget alarm before any other resource; destroy the Redshift
  Serverless workgroup when idle; use the smallest base capacity.

### Delegation order (decided 2026-12-15)

1. External first: Antigravity CLI `D:\Antigravity\bin\agy -p "<brief>" --model <gemini-…> --mode accept-edits`
   (check quota with `agy usage`; Gemini bucket first, then Claude bucket).
2. Only when that quota is exhausted: cheaper Claude subagents (Sonnet/Haiku).
3. Main session: plan, brief, review, verify.
