"""Contract-driven PySpark trip normalisation, validation, and DQ reporting.

Uses only Spark SQL built-in expressions (no Python UDFs) so execution remains
inside the JVM Catalyst engine both locally and on AWS Glue.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from contract.trip_contract import (
    CANONICAL_COLUMN_NAMES,
    CANONICAL_COLUMNS,
    TRIP_KEY_COLUMNS,
    ColumnMapping,
    Rule,
    mappings_for,
    rules_for,
)

_CANONICAL_TYPES: dict[str, str] = {col.name: col.spark_type for col in CANONICAL_COLUMNS}


class ReconciliationError(ValueError):
    """Raised when input row count does not reconcile with accepted + rejected rows."""


@dataclass(frozen=True)
class ValidationResult:
    """Outputs of a contract validation pass over a monthly trip dataset."""

    accepted: DataFrame
    rejected: DataFrame
    report: dict[str, Any]


def _compile_mapping(mapping: ColumnMapping, spark_type: str) -> Column:
    if mapping.kind == "literal":
        return F.lit(mapping.literal_value).cast(spark_type).alias(mapping.canonical)
    if mapping.kind == "null":
        return F.lit(None).cast(spark_type).alias(mapping.canonical)
    if mapping.kind == "column":
        return F.col(mapping.source_columns[0]).cast(spark_type).alias(mapping.canonical)
    if mapping.kind == "sum":
        base_col = F.col(mapping.source_columns[0]).cast("double")
        summed = base_col
        for extra_name in mapping.source_columns[1:]:
            summed = summed + F.coalesce(F.col(extra_name).cast("double"), F.lit(0.0))
        expr = F.when(base_col.isNotNull(), F.round(summed, 2)).otherwise(F.lit(None).cast(spark_type))
        return expr.cast(spark_type).alias(mapping.canonical)
    raise ValueError(f"Unsupported mapping kind: {mapping.kind!r}")


def normalize(df: DataFrame, service: str) -> DataFrame:
    """Project and cast a raw service DataFrame into canonical contract columns."""
    mappings = mappings_for(service)
    required_sources = {src for m in mappings for src in m.source_columns}
    missing = sorted(required_sources - set(df.columns))
    if missing:
        raise ValueError(f"Missing required source columns for service={service!r}: {missing}")

    projections = [_compile_mapping(m, _CANONICAL_TYPES[m.canonical]) for m in mappings]
    return df.select(*projections)


def compile_rule(rule: Rule, year: int, month: int) -> Column:
    """Compile a contract Rule into a null-safe boolean Spark Column (True = valid)."""
    if rule.kind == "not_null":
        col_name = rule.columns[0]
        col = F.col(col_name)
        ok = col.isNotNull()
        if _CANONICAL_TYPES.get(col_name) in ("DOUBLE", "FLOAT"):
            ok = ok & (~F.isnan(col))
        return F.coalesce(ok, F.lit(False))

    if rule.kind == "ts_order":
        pickup_col = F.col(rule.columns[0]).cast("timestamp")
        dropoff_col = F.col(rule.columns[1]).cast("timestamp")
        ok = pickup_col.isNotNull() & dropoff_col.isNotNull() & (dropoff_col > pickup_col)
        return F.coalesce(ok, F.lit(False))

    if rule.kind == "in_month":
        ts_col = F.col(rule.columns[0]).cast("timestamp")
        ok = ts_col.isNotNull() & (F.year(ts_col) == F.lit(int(year))) & (F.month(ts_col) == F.lit(int(month)))
        return F.coalesce(ok, F.lit(False))

    if rule.kind == "max_duration_hours":
        if rule.max_hours is None:
            raise ValueError(f"Rule {rule.rule_id!r} requires max_hours.")
        pickup_col = F.col(rule.columns[0]).cast("timestamp")
        dropoff_col = F.col(rule.columns[1]).cast("timestamp")
        elapsed_micros = F.unix_micros(dropoff_col) - F.unix_micros(pickup_col)
        max_micros = round(float(rule.max_hours) * 3_600_000_000)
        ok = (
            pickup_col.isNotNull()
            & dropoff_col.isNotNull()
            & (elapsed_micros >= F.lit(0))
            & (elapsed_micros <= F.lit(max_micros))
        )
        return F.coalesce(ok, F.lit(False))

    if rule.kind == "num_range":
        col_name = rule.columns[0]
        col = F.col(col_name)
        cond = ~F.isnan(col) if _CANONICAL_TYPES.get(col_name) in ("DOUBLE", "FLOAT") else F.lit(True)
        if rule.min_value is not None:
            cond = cond & (col >= F.lit(rule.min_value))
        if rule.max_value is not None:
            cond = cond & (col <= F.lit(rule.max_value))
        ok = (col.isNull() | (col.isNotNull() & cond)) if rule.allow_null else (col.isNotNull() & cond)
        return F.coalesce(ok, F.lit(False))

    if rule.kind == "in_set":
        col = F.col(rule.columns[0])
        in_allowed = col.isin(*rule.allowed_values) if rule.allowed_values else F.lit(False)
        ok = (col.isNull() | (col.isNotNull() & in_allowed)) if rule.allow_null else (col.isNotNull() & in_allowed)
        return F.coalesce(ok, F.lit(False))

    if rule.kind == "unique_key":
        raise ValueError(
            f"Rule {rule.rule_id!r} has kind 'unique_key' and cannot be compiled as a per-row expression."
        )

    raise ValueError(f"Unsupported rule kind: {rule.kind!r}")


def dq_report(
    service: str,
    year: int,
    month: int,
    input_rows: int,
    accepted_rows: int,
    rejected_rows: int,
    rejection_counts: Mapping[str, int] | None = None,
) -> dict[str, Any]:
    """Build a plain dictionary summarising validation counts and rule rejections."""
    rules = rules_for(service)
    counts = rejection_counts or {}
    in_rows = int(input_rows)
    acc_rows = int(accepted_rows)
    rej_rows = int(rejected_rows)
    accept_rate = round(acc_rows / in_rows, 4) if in_rows > 0 else 0.0
    rejections_by_rule = {rule.rule_id: int(counts.get(rule.rule_id, 0)) for rule in rules}
    reconciled = in_rows == (acc_rows + rej_rows)
    return {
        "service": service,
        "year": int(year),
        "month": int(month),
        "input_rows": in_rows,
        "accepted_rows": acc_rows,
        "rejected_rows": rej_rows,
        "accept_rate": accept_rate,
        "rejections_by_rule": rejections_by_rule,
        "reconciled": reconciled,
    }


def reconcile(report: Mapping[str, Any]) -> None:
    """Verify input_rows == accepted_rows + rejected_rows or raise ReconciliationError."""
    in_rows = int(report["input_rows"])
    acc_rows = int(report["accepted_rows"])
    rej_rows = int(report["rejected_rows"])
    if in_rows != acc_rows + rej_rows:
        raise ReconciliationError(
            f"Row count reconciliation failed for service={report.get('service')!r} "
            f"({report.get('year')}-{report.get('month')}): "
            f"input_rows={in_rows} != accepted_rows={acc_rows} + rejected_rows={rej_rows}."
        )


def validate(
    df: DataFrame,
    service: str,
    year: int,
    month: int,
    *,
    expected_input_rows: int | None = None,
) -> ValidationResult:
    """Validate trip records against the service contract and reconcile row counts.

    Accepted and per-rule rejected counts are computed in a single aggregation over
    the rule-scored DataFrame without caching or persisting intermediate datasets.
    When ``expected_input_rows`` is given (e.g. an authoritative count from an
    ingestion manifest), it is recorded as ``input_rows`` in the report so
    ``reconcile()`` compares it against ``accepted_rows + rejected_rows``; when
    ``None``, ``canonical_df.count()`` is used as ``input_rows``.
    """
    rules = rules_for(service)
    if not (1 <= int(month) <= 12):
        raise ValueError(f"Invalid month {month!r}; expected integer in 1..12.")

    if set(CANONICAL_COLUMN_NAMES).issubset(set(df.columns)):
        canonical_df = df.select(
            *[F.col(col.name).cast(col.spark_type).alias(col.name) for col in CANONICAL_COLUMNS]
        )
    else:
        canonical_df = normalize(df, service)

    row_rules = [rule for rule in rules if rule.kind != "unique_key"]
    unique_rules = [rule for rule in rules if rule.kind == "unique_key"]

    failing_exprs = [
        F.when(~compile_rule(rule, year=year, month=month), F.lit(rule.rule_id))
        for rule in row_rules
    ]
    rejection_col = F.coalesce(*failing_exprs) if failing_exprs else F.lit(None).cast("string")

    trip_key_parts = [
        F.coalesce(F.col(col_name).cast("string"), F.lit(""))
        for col_name in TRIP_KEY_COLUMNS
    ]
    trip_key_col = F.sha2(F.concat_ws("|", *trip_key_parts), 256)

    scored = canonical_df.withColumn("rejection_rule", rejection_col).withColumn("trip_key", trip_key_col)

    if unique_rules:
        unique_rule_id = unique_rules[0].rule_id
        row_num_col = "_trip_key_row_num"
        dedup_window = Window.partitionBy("trip_key").orderBy(
            F.col("rejection_rule").isNotNull().asc(),
            *[F.col(col_name).asc_nulls_last() for col_name in CANONICAL_COLUMN_NAMES],
        )
        scored = (
            scored.withColumn(row_num_col, F.row_number().over(dedup_window))
            .withColumn(
                "rejection_rule",
                F.when(
                    F.col("rejection_rule").isNull() & (F.col(row_num_col) > F.lit(1)),
                    F.lit(unique_rule_id),
                ).otherwise(F.col("rejection_rule")),
            )
            .drop(row_num_col)
        )

    accepted = scored.filter(F.col("rejection_rule").isNull()).select(
        *CANONICAL_COLUMN_NAMES,
        "trip_key",
        F.to_date(F.col("pickup_ts")).alias("pickup_date"),
    )
    rejected = scored.filter(F.col("rejection_rule").isNotNull()).select(
        *CANONICAL_COLUMN_NAMES,
        "trip_key",
        "rejection_rule",
    )

    grouped = scored.groupBy("rejection_rule").count().collect()
    accepted_rows = 0
    rejection_counts: dict[str, int] = {}
    for row in grouped:
        rule_id = row["rejection_rule"]
        row_count = int(row["count"])
        if rule_id is None:
            accepted_rows += row_count
        else:
            rejection_counts[str(rule_id)] = row_count
    rejected_rows = sum(rejection_counts.values())
    input_rows = int(expected_input_rows) if expected_input_rows is not None else canonical_df.count()

    report = dq_report(
        service=service,
        year=year,
        month=month,
        input_rows=input_rows,
        accepted_rows=accepted_rows,
        rejected_rows=rejected_rows,
        rejection_counts=rejection_counts,
    )
    reconcile(report)
    return ValidationResult(accepted=accepted, rejected=rejected, report=report)
