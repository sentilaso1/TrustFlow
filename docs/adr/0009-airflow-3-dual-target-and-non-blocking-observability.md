# ADR 0009: Airflow 3 with Per-Run `local`/`aws` Targets and Non-Blocking Observability Writes

- **Status:** Accepted
- **Date:** 2026-12-16

## Context

TrustFlow needs workflow orchestration across ingestion, landing-manifest checks, PySpark contract validation, warehouse loading, dbt builds, end-to-end count reconciliation, and 12-month backfills—while keeping cloud spend near zero. Managed Airflow on AWS (Amazon MWAA) charges roughly `$300+/month` continuously even when zero DAGs run, which violates the project's sub-`$1` development budget.

At the same time, maintaining separate "local DAGs" and "AWS DAGs" invites orchestration drift where local smoke runs succeed while cloud operator wiring breaks. Finally, coupling telemetry sinks (CloudWatch `PutMetricData` or warehouse `ops.*` metric tables) tightly to pipeline completion risks failing an otherwise valid, fully reconciled 20M-row load if a metrics endpoint experiences a transient hiccup.

## Decision

1. **Self-Hosted Apache Airflow 3.4.1 in Docker Compose ([infra/docker-compose.yml](../../infra/docker-compose.yml))**: Run Airflow `3.4.1` (`api-server`, `scheduler`, `dag-processor`, and `triggerer` under `LocalExecutor`) alongside PostgreSQL 16, `statsd-exporter`, Prometheus, and Grafana at **$0** cloud orchestration cost, validated in CI via Airflow `DagBag` integrity tests ([.github/workflows/ci.yml](../../.github/workflows/ci.yml)).
2. **Unified Dual-Target DAGs (`target: "local" | "aws"`)**: Parameterize [dags/trustflow_monthly.py](../../dags/trustflow_monthly.py), [dags/trustflow_reference.py](../../dags/trustflow_reference.py), and [dags/trustflow_backfill_2024.py](../../dags/trustflow_backfill_2024.py) with a runtime `target` parameter (`"local"` default, `"aws"` for S3/Glue/Redshift):
   - Use dedicated lightweight resolver tasks (`resolve_local_services`, `resolve_aws_services`, `resolve_aws_manifest_kwargs`, `resolve_aws_glue_kwargs`) returning typed lists, matching Airflow 3's rule that dynamic `.expand()` / `.expand_kwargs()` maps over a task's full `return_value`.
   - On `target="aws"`, run `S3KeySensor(deferrable=True)` and `GlueJobOperator(deferrable=True)` on the Airflow `triggerer` so worker slots are not held idle while waiting for S3 manifests or Glue jobs.
   - Rejoin both execution branches at `load` (`trigger_rule="none_failed_min_one_success"`) -> `dbt_build` -> `reconcile_marts` -> `publish_run_summary`.
3. **Non-Blocking Observability Invariant**: Always write the lake artifact `runs/year=YYYY/month=MM/run_summary.json` first, then wrap auxiliary telemetry writes—CloudWatch `PutMetricData` in [glue/metrics.py](../../glue/metrics.py) and warehouse `ops.pipeline_runs` / `ops.service_runs` / `ops.rejections` persistence in `publish_run_summary` ([loader/ops.py](../../loader/ops.py))—in `try / except` blocks that log warnings without raising. Provide `make obs-backfill` ([scripts/backfill_ops_history.py](../../scripts/backfill_ops_history.py)) to deterministically replay `ops.*` tables from lake JSON files whenever needed.

## Consequences

### Positive

- **$0** ongoing cloud orchestration cost, while retaining Airflow 3 task mapping, Asset outlets (`trustflow://marts/fct_trips`), deferrable AWS operators, and bounded backfill concurrency (`MAX_CONCURRENT_MONTHS = 2`).
- One DAG codebase exercises both targets, and `DagBag` import/structure validation runs automatically on every pull request against pinned `apache-airflow==3.4.1` constraints.
- Data plane reliability is decoupled from monitoring sink availability: a transient CloudWatch API throttle or `ops.*` write hiccup can never mark a reconciled data partition failed or trigger a wasteful re-load, and `ops.*` state is 100% recoverable from `runs/` + `quality/` artifacts.

### Negative

- Local Docker Airflow relies on the host machine remaining awake during manual triggers or backfills rather than providing a 24/7 cloud control plane.
- Airflow 3's dynamic mapping restriction (mapping over a task's `return_value` rather than subscripted XCom dictionary keys) adds four small resolver tasks to the `trustflow_monthly` graph.

## Alternatives Considered

- **Amazon MWAA (Managed Workflows for Apache Airflow)**: Rejected immediately due to continuous hourly environment charges incompatible with a frugal batch workload.
- **AWS Step Functions**: Rejected because running `dbt build`, local offline dev/CI parity, and Python-shared contract helpers cleanly across both local Postgres and AWS targets is much simpler in containerized Airflow 3.
- **Separate `trustflow_monthly_local` and `trustflow_monthly_aws` DAG files**: Rejected because duplicating task graphs causes parameter, retry, and reconciliation drift between environments.

## Evidence

- Airflow 3 stack & DAGs: [infra/docker-compose.yml](../../infra/docker-compose.yml), [dags/trustflow_monthly.py](../../dags/trustflow_monthly.py), [dags/trustflow_reference.py](../../dags/trustflow_reference.py), [dags/trustflow_backfill_2024.py](../../dags/trustflow_backfill_2024.py).
- Non-blocking observability & replay: [glue/metrics.py](../../glue/metrics.py), [loader/ops.py](../../loader/ops.py), [scripts/backfill_ops_history.py](../../scripts/backfill_ops_history.py), [infra/observability/](../../infra/observability/prometheus.yml), [infra/terraform/observability.tf](../../infra/terraform/observability.tf).
- Measured on Airflow `3.4.1` (`LocalExecutor`, Docker):
  - `trustflow_monthly` completed end to end on `target="local"` for `yellow` `2024-01` in **192 s** (ingest skipped `0.1 s`, Spark transform `28.6 s`, PostgreSQL load `88.6 s`, `dbt build` `45.4 s`, mart reconciliation `0.2 s`), reconciling `2,964,624` input -> `2,926,133` accepted -> `2,926,133` loaded -> `2,926,133` `fct_trips` rows and populating `runs/year=2024/month=01/run_summary.json` plus `ops.*`.
  - Local observability feeds Airflow StatsD -> Prometheus and two provisioned Grafana dashboards (*TrustFlow — Data Quality* and *TrustFlow — Pipeline Operations*). On AWS, 8 custom CloudWatch metrics, 6 alarms, 1 Glue-failure EventBridge rule, SNS email alerts, and 1 CloudWatch dashboard are applied via Terraform.
