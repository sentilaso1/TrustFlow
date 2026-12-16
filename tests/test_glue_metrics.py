"""Unit tests for glue.metrics (no AWS access)."""

from __future__ import annotations

from typing import Any

from glue.metrics import publish_run_metrics

REPORT = {
    "service": "yellow",
    "accept_rate": 0.97,
    "input_rows": 1000,
    "rejected_rows": 30,
    "duration_seconds": 123.5,
}


class FakeCloudWatch:
    def __init__(self, fail: bool = False) -> None:
        self.calls: list[dict[str, Any]] = []
        self.fail = fail

    def put_metric_data(self, **kwargs: Any) -> None:
        if self.fail:
            raise RuntimeError("boom")
        self.calls.append(kwargs)


def test_publishes_exact_metric_data() -> None:
    client = FakeCloudWatch()
    assert publish_run_metrics(REPORT, client) is True
    dims = [{"Name": "Service", "Value": "yellow"}]
    assert client.calls == [
        {
            "Namespace": "TrustFlow",
            "MetricData": [
                {"MetricName": "AcceptRate", "Dimensions": dims, "Value": 0.97, "Unit": "None"},
                {"MetricName": "InputRows", "Dimensions": dims, "Value": 1000.0, "Unit": "Count"},
                {"MetricName": "RejectedRows", "Dimensions": dims, "Value": 30.0, "Unit": "Count"},
                {
                    "MetricName": "RunDurationSeconds",
                    "Dimensions": dims,
                    "Value": 123.5,
                    "Unit": "Seconds",
                },
            ],
        }
    ]


def test_failure_is_swallowed() -> None:
    assert publish_run_metrics(REPORT, FakeCloudWatch(fail=True)) is False


def test_bad_report_is_swallowed() -> None:
    assert publish_run_metrics({"service": "yellow"}, FakeCloudWatch()) is False
