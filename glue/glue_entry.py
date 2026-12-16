"""AWS Glue PySpark entrypoint for the TrustFlow monthly validation job."""

from __future__ import annotations

import json
import sys
import uuid

from awsglue.utils import getResolvedOptions
from pyspark.sql import SparkSession

from glue.job import JobArgs, run
from glue.metrics import publish_run_metrics
from glue.storage import S3Storage


def main() -> None:
    """Resolve AWS Glue job arguments, run the ETL job, and log the DQ report JSON."""
    # getResolvedOptions already registers --JOB_RUN_ID itself (requesting it again raises
    # "conflicting option string"); it is returned in the result when Glue passes it.
    resolved = getResolvedOptions(sys.argv, ["JOB_NAME", "service", "year", "month", "lake_bucket"])
    args = JobArgs(
        service=resolved["service"],
        year=int(resolved["year"]),
        month=int(resolved["month"]),
        run_id=resolved.get("JOB_RUN_ID") or str(uuid.uuid4()),
    )
    spark = SparkSession.builder.getOrCreate()
    report = run(spark, S3Storage(resolved["lake_bucket"]), args)
    print(json.dumps(report, sort_keys=True))
    publish_run_metrics(report)


if __name__ == "__main__":
    main()
