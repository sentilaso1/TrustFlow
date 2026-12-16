"""Publish per-run pipeline metrics to CloudWatch (namespace ``TrustFlow``)."""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)

NAMESPACE = "TrustFlow"


def build_metric_data(report: dict[str, Any]) -> list[dict[str, Any]]:
    """Translate a run report into CloudWatch ``MetricData`` entries (dimension Service)."""
    dims = [{"Name": "Service", "Value": str(report["service"])}]
    return [
        {
            "MetricName": "AcceptRate",
            "Dimensions": dims,
            "Value": float(report["accept_rate"]),
            "Unit": "None",
        },
        {
            "MetricName": "InputRows",
            "Dimensions": dims,
            "Value": float(report["input_rows"]),
            "Unit": "Count",
        },
        {
            "MetricName": "RejectedRows",
            "Dimensions": dims,
            "Value": float(report["rejected_rows"]),
            "Unit": "Count",
        },
        {
            "MetricName": "RunDurationSeconds",
            "Dimensions": dims,
            "Value": float(report["duration_seconds"]),
            "Unit": "Seconds",
        },
    ]


def publish_run_metrics(report: dict[str, Any], cloudwatch_client: Any = None) -> bool:
    """Send run metrics; return True on success. Never raises, so metrics cannot fail a job."""
    try:
        client = cloudwatch_client
        if client is None:
            import boto3

            client = boto3.client("cloudwatch")
        client.put_metric_data(Namespace=NAMESPACE, MetricData=build_metric_data(report))
    except Exception:  # noqa: BLE001 - observability must not break the pipeline
        logger.warning("could not publish run metrics", exc_info=True)
        return False
    return True
