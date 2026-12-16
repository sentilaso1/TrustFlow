# ADR 0005: AWS Glue `STANDARD` Execution Class with a 15-Minute Timeout Cap

- **Status:** Accepted
- **Date:** 2026-12-15

## Context

TrustFlow's batch validation job is non-urgent monthly ETL, making AWS Glue's `FLEX` execution class look attractive on paper because `FLEX` advertises a lower per-DPU-hour rate than `STANDARD` by running on spare capacity.

On the first real AWS Glue 5.0 run (`yellow` `2024-01`, `2 x G.1X` workers), we configured `execution_class = "FLEX"`. In practice, the Spark driver node booted while the executor remained stuck in `PENDING_EXECUTION` waiting for spare capacity for roughly **25 minutes**. Crucially, AWS Glue billed DPU-seconds for the active driver while waiting on executors: cancelling the stalled run consumed **3,293 DPU-seconds** (about **$0.27**) with zero rows processed.

## Decision

Configure `trustflow-validate` ([infra/terraform/glue_job.tf](../../infra/terraform/glue_job.tf)) with:

1. **`execution_class = "STANDARD"`** on Glue `5.0` with `2 x G.1X` workers (`var.glue_workers = 2`), allocating dedicated workers immediately rather than queueing on spare capacity.
2. **Strict Cost Caps (`timeout = 15` minutes, `max_retries = 0`)**: Set `var.glue_timeout_minutes = 15` and disable automatic Glue-level retries (`max_retries = 0`) so a stalled shuffle or capacity anomaly cannot silently burn DPU-hours.
3. **Runtime & Failure Alerts**: Pair the job cap with a custom CloudWatch duration alarm (`trustflow-<service>-run-duration-high` at `600 s`) and an EventBridge rule (`trustflow-glue-job-failed`) routed to SNS email ([infra/terraform/observability.tf](../../infra/terraform/observability.tf)).

## Consequences

### Positive

- Immediate, predictable worker startup and 9x lower actual spend on the measured workload: switching from `FLEX` to `STANDARD` processed `yellow` `2024-01` (`2,964,624` rows) end to end—including post-write storage reconciliation—in **126 s** (`252 DPU-seconds`, about **$0.03**), compared to **$0.27** wasted on the cancelled 25-minute `FLEX` wait.
- Worst-case cost per Glue invocation is hard-capped at `2 DPU x 15 min = 30 DPU-minutes` (`1,800 DPU-seconds`), with zero automatic retry amplification.

### Negative

- `STANDARD` carries a higher nominal per-DPU-hour sticker price (`$0.44/DPU-hour` vs `$0.29/DPU-hour` for `FLEX`), so if a massive multi-hour job ever ran with zero capacity queue wait, `STANDARD` would cost ~52% more per compute minute. For 2-minute monthly partitions, eliminating driver idle wait dominates sticker-rate savings.
- Setting `max_retries = 0` on Glue delegates retry policy exclusively to Airflow (or manual operator re-trigger) rather than transparent Glue-side retries.

## Alternatives Considered

- **Keeping Glue `FLEX` with a shorter timeout**: Rejected because even a 10-minute timeout under spare-capacity starvation would repeatedly fail DAG runs while still billing idle driver DPU-minutes on every attempt.
- **Amazon EMR Serverless**: Rejected because setting up an EMR Serverless application, warm/pre-initialized capacity tuning, and separate IAM/S3 log plumbing adds complexity without meaningful cost savings at `252 DPU-seconds` (`~$0.03`) per monthly Glue run.
- **Running PySpark inside ECS Fargate**: Rejected because Glue 5.0 provides managed Spark 3.5 + Python 3.11 out of the box with zero container image maintenance or cluster lifecycle management.

## Evidence

- Glue job configuration: [infra/terraform/glue_job.tf](../../infra/terraform/glue_job.tf), [infra/terraform/variables.tf](../../infra/terraform/variables.tf) (`glue_workers = 2`, `glue_timeout_minutes = 15`).
- Duration alarm and failure EventBridge rule: [infra/terraform/observability.tf](../../infra/terraform/observability.tf).
- Measured on AWS Glue 5.0 (`yellow` `2024-01`):
  - Initial `FLEX` attempt: executor stayed in `PENDING_EXECUTION` for ~**25 minutes** while the driver accrued **3,293 DPU-seconds** (~**$0.27**) before cancellation.
  - `STANDARD` (`2 x G.1X`): completed in **126 s** (**252 DPU-seconds**, ~**$0.03**), writing `31` daily partitions under `curated/` (`2,926,133` accepted + `38,491` quarantined = `2,964,624` reconciled). Total AWS spend across the entire project so far remains well under **$1** (most of which was the single `FLEX` incident).
