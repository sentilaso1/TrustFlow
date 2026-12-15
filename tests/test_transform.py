"""PySpark unit tests for trip normalisation, validation, precedence, and DQ reconciliation."""

from __future__ import annotations

from datetime import date, datetime, timezone
from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from contract.trip_contract import CANONICAL_COLUMN_NAMES, rules_for
from glue.transform import ReconciliationError, normalize, reconcile, validate

YELLOW_SCHEMA = StructType(
    [
        StructField("VendorID", IntegerType(), True),
        StructField("tpep_pickup_datetime", TimestampType(), True),
        StructField("tpep_dropoff_datetime", TimestampType(), True),
        StructField("passenger_count", LongType(), True),
        StructField("trip_distance", DoubleType(), True),
        StructField("RatecodeID", LongType(), True),
        StructField("store_and_fwd_flag", StringType(), True),
        StructField("PULocationID", IntegerType(), True),
        StructField("DOLocationID", IntegerType(), True),
        StructField("payment_type", LongType(), True),
        StructField("fare_amount", DoubleType(), True),
        StructField("extra", DoubleType(), True),
        StructField("mta_tax", DoubleType(), True),
        StructField("tip_amount", DoubleType(), True),
        StructField("tolls_amount", DoubleType(), True),
        StructField("improvement_surcharge", DoubleType(), True),
        StructField("total_amount", DoubleType(), True),
        StructField("congestion_surcharge", DoubleType(), True),
        StructField("Airport_fee", DoubleType(), True),
    ]
)

FHVHV_SCHEMA = StructType(
    [
        StructField("hvfhs_license_num", StringType(), True),
        StructField("dispatching_base_num", StringType(), True),
        StructField("originating_base_num", StringType(), True),
        StructField("request_datetime", TimestampType(), True),
        StructField("on_scene_datetime", TimestampType(), True),
        StructField("pickup_datetime", TimestampType(), True),
        StructField("dropoff_datetime", TimestampType(), True),
        StructField("PULocationID", IntegerType(), True),
        StructField("DOLocationID", IntegerType(), True),
        StructField("trip_miles", DoubleType(), True),
        StructField("trip_time", LongType(), True),
        StructField("base_passenger_fare", DoubleType(), True),
        StructField("tolls", DoubleType(), True),
        StructField("bcf", DoubleType(), True),
        StructField("sales_tax", DoubleType(), True),
        StructField("congestion_surcharge", DoubleType(), True),
        StructField("airport_fee", DoubleType(), True),
        StructField("tips", DoubleType(), True),
        StructField("driver_pay", DoubleType(), True),
        StructField("shared_request_flag", StringType(), True),
        StructField("shared_match_flag", StringType(), True),
        StructField("access_a_ride_flag", StringType(), True),
        StructField("wav_request_flag", StringType(), True),
        StructField("wav_match_flag", StringType(), True),
    ]
)


def _utc(year: int, month: int, day: int, hour: int = 0, minute: int = 0, second: int = 0) -> datetime:
    return datetime(year, month, day, hour, minute, second, tzinfo=timezone.utc)


def _yellow_row(**overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "VendorID": 2,
        "tpep_pickup_datetime": _utc(2024, 1, 15, 10, 0, 0),
        "tpep_dropoff_datetime": _utc(2024, 1, 15, 10, 25, 0),
        "passenger_count": 2,
        "trip_distance": 3.5,
        "RatecodeID": 1,
        "store_and_fwd_flag": "N",
        "PULocationID": 161,
        "DOLocationID": 236,
        "payment_type": 1,
        "fare_amount": 18.5,
        "extra": 1.0,
        "mta_tax": 0.5,
        "tip_amount": 0.0,
        "tolls_amount": 0.0,
        "improvement_surcharge": 1.0,
        "total_amount": 23.5,
        "congestion_surcharge": 2.5,
        "Airport_fee": 0.0,
    }
    row.update(overrides)
    return row


def _fhvhv_row(**overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "hvfhs_license_num": "HV0003",
        "dispatching_base_num": "B03404",
        "originating_base_num": "B03404",
        "request_datetime": _utc(2024, 1, 15, 9, 55, 0),
        "on_scene_datetime": _utc(2024, 1, 15, 9, 58, 0),
        "pickup_datetime": _utc(2024, 1, 15, 10, 0, 0),
        "dropoff_datetime": _utc(2024, 1, 15, 10, 20, 0),
        "PULocationID": 138,
        "DOLocationID": 162,
        "trip_miles": 8.4,
        "trip_time": 1200,
        "base_passenger_fare": 32.0,
        "tolls": 6.94,
        "bcf": 1.1,
        "sales_tax": 3.45,
        "congestion_surcharge": 2.75,
        "airport_fee": 2.5,
        "tips": 0.0,
        "driver_pay": 24.5,
        "shared_request_flag": "N",
        "shared_match_flag": "N",
        "access_a_ride_flag": "N",
        "wav_request_flag": "N",
        "wav_match_flag": "N",
    }
    row.update(overrides)
    return row


def _build_yellow_suite_df(spark: SparkSession) -> tuple[DataFrame, dict[float, str]]:
    """Build 1 clean row + 1 failing row per yellow rule tagged by distinct tip_amount."""
    tagged_cases: list[tuple[float, str | None, dict[str, Any]]] = [
        (0.0, None, {}),
        (1.0, "pickup_ts_not_null", {"tpep_pickup_datetime": None}),
        (2.0, "dropoff_ts_not_null", {"tpep_dropoff_datetime": None}),
        (
            3.0,
            "dropoff_after_pickup",
            {
                "tpep_pickup_datetime": _utc(2024, 1, 15, 10, 30, 0),
                "tpep_dropoff_datetime": _utc(2024, 1, 15, 10, 15, 0),
            },
        ),
        (
            4.0,
            "pickup_in_month",
            {
                "tpep_pickup_datetime": _utc(2024, 2, 1, 0, 5, 0),
                "tpep_dropoff_datetime": _utc(2024, 2, 1, 0, 25, 0),
            },
        ),
        (
            5.0,
            "max_duration_24h",
            {
                "tpep_pickup_datetime": _utc(2024, 1, 15, 10, 0, 0),
                "tpep_dropoff_datetime": _utc(2024, 1, 16, 12, 0, 0),
            },
        ),
        (6.0, "pu_location_id_range", {"PULocationID": 266}),
        (7.0, "do_location_id_range", {"DOLocationID": 0}),
        (8.0, "trip_distance_mi_range", {"trip_distance": 500.5}),
        (9.0, "fare_amount_range", {"fare_amount": -5.0}),
        (10.0, "total_amount_non_negative", {"fare_amount": 10.0, "total_amount": -2.5}),
        (11.0, "passenger_count_range", {"passenger_count": 10}),
        (12.0, "payment_type_in_set", {"payment_type": 9}),
        (13.0, "yellow_vendor_code_in_set", {"VendorID": 9}),
    ]
    rows = [_yellow_row(tip_amount=tag, **overrides) for tag, _, overrides in tagged_cases]
    expected_bad = {tag: rule_id for tag, rule_id, _ in tagged_cases if rule_id is not None}
    return spark.createDataFrame(rows, schema=YELLOW_SCHEMA), expected_bad


def _build_fhvhv_suite_df(spark: SparkSession) -> tuple[DataFrame, dict[float, str]]:
    """Build 1 clean row + 1 failing row per fhvhv rule tagged by distinct tips."""
    tagged_cases: list[tuple[float, str | None, dict[str, Any]]] = [
        (0.0, None, {}),
        (1.0, "pickup_ts_not_null", {"pickup_datetime": None}),
        (2.0, "dropoff_ts_not_null", {"dropoff_datetime": None}),
        (
            3.0,
            "dropoff_after_pickup",
            {
                "pickup_datetime": _utc(2024, 1, 15, 11, 0, 0),
                "dropoff_datetime": _utc(2024, 1, 15, 11, 0, 0),
            },
        ),
        (
            4.0,
            "pickup_in_month",
            {
                "pickup_datetime": _utc(2023, 12, 31, 23, 50, 0),
                "dropoff_datetime": _utc(2024, 1, 1, 0, 10, 0),
            },
        ),
        (
            5.0,
            "max_duration_24h",
            {
                "pickup_datetime": _utc(2024, 1, 10, 8, 0, 0),
                "dropoff_datetime": _utc(2024, 1, 11, 8, 0, 1),
            },
        ),
        (6.0, "pu_location_id_range", {"PULocationID": None}),
        (7.0, "do_location_id_range", {"DOLocationID": 300}),
        (8.0, "trip_distance_mi_range", {"trip_miles": -0.1}),
        (9.0, "fare_amount_range", {"base_passenger_fare": 5000.01}),
        (10.0, "total_amount_non_negative", {"base_passenger_fare": 10.0, "tolls": -50.0}),
        (11.0, "fhvhv_vendor_code_in_set", {"hvfhs_license_num": "HV9999"}),
    ]
    rows = [_fhvhv_row(tips=tag, **overrides) for tag, _, overrides in tagged_cases]
    expected_bad = {tag: rule_id for tag, rule_id, _ in tagged_cases if rule_id is not None}
    return spark.createDataFrame(rows, schema=FHVHV_SCHEMA), expected_bad


def test_yellow_validation_rules_and_report(spark: SparkSession) -> None:
    raw_df, expected_bad = _build_yellow_suite_df(spark)
    expected_rule_ids = {r.rule_id for r in rules_for("yellow")}
    assert set(expected_bad.values()) == expected_rule_ids

    norm_df = normalize(raw_df, "yellow")
    assert tuple(norm_df.columns) == CANONICAL_COLUMN_NAMES

    result = validate(norm_df, "yellow", 2024, 1)

    assert result.accepted.columns == [*CANONICAL_COLUMN_NAMES, "trip_key", "pickup_date"]
    assert result.rejected.columns == [*CANONICAL_COLUMN_NAMES, "rejection_rule"]

    accepted_rows = result.accepted.collect()
    assert len(accepted_rows) == 1
    clean = accepted_rows[0]
    assert clean["service"] == "yellow"
    assert clean["vendor_code"] == "2"
    assert len(clean["trip_key"]) == 64
    assert clean["pickup_date"] == date(2024, 1, 15)

    actual_bad = {float(row["tip_amount"]): row["rejection_rule"] for row in result.rejected.collect()}
    assert actual_bad == expected_bad

    report = result.report
    assert report["service"] == "yellow"
    assert report["year"] == 2024
    assert report["month"] == 1
    assert report["input_rows"] == 14
    assert report["accepted_rows"] == 1
    assert report["rejected_rows"] == 13
    assert report["accept_rate"] == round(1 / 14, 4)
    assert report["reconciled"] is True
    assert report["rejections_by_rule"] == {r.rule_id: 1 for r in rules_for("yellow")}


def test_fhvhv_validation_rules_and_report(spark: SparkSession) -> None:
    raw_df, expected_bad = _build_fhvhv_suite_df(spark)
    expected_rule_ids = {r.rule_id for r in rules_for("fhvhv")}
    assert set(expected_bad.values()) == expected_rule_ids

    norm_df = normalize(raw_df, "fhvhv")
    assert tuple(norm_df.columns) == CANONICAL_COLUMN_NAMES
    assert "driver_pay" not in norm_df.columns

    result = validate(norm_df, "fhvhv", 2024, 1)

    accepted_rows = result.accepted.collect()
    assert len(accepted_rows) == 1
    clean = accepted_rows[0]
    assert clean["service"] == "fhvhv"
    assert clean["passenger_count"] is None
    assert clean["payment_type"] is None
    assert clean["vendor_code"] == "HV0003"
    assert clean["total_amount"] == pytest.approx(48.74)
    assert len(clean["trip_key"]) == 64
    assert clean["pickup_date"] == date(2024, 1, 15)

    actual_bad = {float(row["tip_amount"]): row["rejection_rule"] for row in result.rejected.collect()}
    assert actual_bad == expected_bad

    report = result.report
    assert report["service"] == "fhvhv"
    assert report["input_rows"] == 12
    assert report["accepted_rows"] == 1
    assert report["rejected_rows"] == 11
    assert report["accept_rate"] == round(1 / 12, 4)
    assert report["reconciled"] is True
    assert report["rejections_by_rule"] == {r.rule_id: 1 for r in rules_for("fhvhv")}


def test_rejection_precedence_and_optional_nulls(spark: SparkSession) -> None:
    rows = [
        _yellow_row(tip_amount=0.0, passenger_count=None),
        _yellow_row(tip_amount=1.0, PULocationID=999, fare_amount=-10.0),
        _yellow_row(
            tip_amount=2.0,
            tpep_pickup_datetime=_utc(2024, 1, 15, 12, 0, 0),
            tpep_dropoff_datetime=_utc(2024, 1, 15, 11, 0, 0),
            VendorID=99,
        ),
    ]
    df = spark.createDataFrame(rows, schema=YELLOW_SCHEMA)
    result = validate(df, "yellow", 2024, 1)

    assert result.report["accepted_rows"] == 1
    assert result.report["rejected_rows"] == 2
    assert set(result.report["rejections_by_rule"].keys()) == {r.rule_id for r in rules_for("yellow")}
    assert result.report["rejections_by_rule"]["passenger_count_range"] == 0

    by_tag = {float(r["tip_amount"]): r["rejection_rule"] for r in result.rejected.collect()}
    assert by_tag[1.0] == "pu_location_id_range"
    assert by_tag[2.0] == "dropoff_after_pickup"


def test_reconcile_raises_on_tampered_report(spark: SparkSession) -> None:
    df = spark.createDataFrame([_yellow_row()], schema=YELLOW_SCHEMA)
    result = validate(df, "yellow", 2024, 1)
    reconcile(result.report)

    tampered = dict(result.report)
    tampered["accepted_rows"] = tampered["accepted_rows"] + 1
    with pytest.raises(ReconciliationError):
        reconcile(tampered)


def test_validate_expected_input_rows_reconciliation(spark: SparkSession) -> None:
    rows = [
        _yellow_row(tip_amount=0.0),
        _yellow_row(tip_amount=1.0, fare_amount=-5.0),
    ]
    df = spark.createDataFrame(rows, schema=YELLOW_SCHEMA)

    with pytest.raises(ReconciliationError):
        validate(df, "yellow", 2024, 1, expected_input_rows=len(rows) + 1)

    result = validate(df, "yellow", 2024, 1, expected_input_rows=len(rows))
    assert result.report["input_rows"] == len(rows)
    assert result.report["accepted_rows"] == 1
    assert result.report["rejected_rows"] == 1
    assert result.report["reconciled"] is True


def test_validate_idempotency_yields_identical_trip_keys(spark: SparkSession) -> None:
    yellow_rows = [
        _yellow_row(tip_amount=1.0, PULocationID=100),
        _yellow_row(tip_amount=2.5, PULocationID=200),
        _yellow_row(tip_amount=3.0, fare_amount=-1.0),
    ]
    df = spark.createDataFrame(yellow_rows, schema=YELLOW_SCHEMA)

    first = validate(df, "yellow", 2024, 1)
    second = validate(df, "yellow", 2024, 1)

    first_keys = {row["trip_key"] for row in first.accepted.collect()}
    second_keys = {row["trip_key"] for row in second.accepted.collect()}
    assert len(first_keys) == 2
    assert first_keys == second_keys
    assert first.report == second.report
