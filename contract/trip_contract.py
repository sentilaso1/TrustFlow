"""Single-source data contract for NYC TLC 2024 Yellow and HVFHV trip datasets.

This module uses only the Python standard library so it can run in lightweight
CI checks, Lambda functions, and documentation generators without PySpark.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Literal

Service = Literal["yellow", "fhvhv"]
Sensitivity = Literal["public", "internal", "confidential"]
RuleKind = Literal[
    "not_null",
    "num_range",
    "in_set",
    "ts_order",
    "in_month",
    "max_duration_hours",
    "unique_key",
]
MappingKind = Literal["literal", "column", "null", "sum"]

SERVICES: tuple[Service, ...] = ("yellow", "fhvhv")
SENSITIVITY_LEVELS: tuple[Sensitivity, ...] = ("public", "internal", "confidential")
RULE_KINDS: tuple[RuleKind, ...] = (
    "not_null",
    "num_range",
    "in_set",
    "ts_order",
    "in_month",
    "max_duration_hours",
    "unique_key",
)

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DICTIONARY_PATH = REPO_ROOT / "docs" / "governance" / "DATA_DICTIONARY.md"


@dataclass(frozen=True)
class SourceColumn:
    """Raw column declared in a monthly NYC TLC Parquet file."""

    name: str
    spark_type: str
    sensitivity: Sensitivity
    description: str


@dataclass(frozen=True)
class CanonicalColumn:
    """Normalised column shared across all supported trip services."""

    name: str
    spark_type: str
    sensitivity: Sensitivity
    description: str


@dataclass(frozen=True)
class ColumnMapping:
    """Mapping from service-specific source column(s) into a canonical column."""

    canonical: str
    kind: MappingKind
    source_columns: tuple[str, ...] = ()
    literal_value: str | None = None
    note: str = ""


@dataclass(frozen=True)
class Rule:
    """Validation rule evaluated in declared precedence order against canonical columns."""

    rule_id: str
    kind: RuleKind
    columns: tuple[str, ...]
    description: str
    services: tuple[Service, ...] = SERVICES
    min_value: int | float | None = None
    max_value: int | float | None = None
    allowed_values: tuple[int | str, ...] = ()
    max_hours: float | None = None
    allow_null: bool = False

    @property
    def column(self) -> str:
        """Primary canonical column targeted by this rule."""
        return self.columns[0]


SOURCE_COLUMNS: dict[Service, tuple[SourceColumn, ...]] = {
    "yellow": (
        SourceColumn("VendorID", "INT", "internal", "TPEP technology provider code."),
        SourceColumn(
            "tpep_pickup_datetime",
            "TIMESTAMP",
            "internal",
            "Date and time when the taximeter was engaged.",
        ),
        SourceColumn(
            "tpep_dropoff_datetime",
            "TIMESTAMP",
            "internal",
            "Date and time when the taximeter was disengaged.",
        ),
        SourceColumn(
            "passenger_count",
            "BIGINT",
            "public",
            "Driver-entered number of passengers in the vehicle.",
        ),
        SourceColumn(
            "trip_distance",
            "DOUBLE",
            "public",
            "Elapsed trip distance in miles reported by the taximeter.",
        ),
        SourceColumn("RatecodeID", "BIGINT", "public", "Final rate code in effect at trip end."),
        SourceColumn(
            "store_and_fwd_flag",
            "STRING",
            "public",
            "Whether the trip record was held in vehicle memory before forwarding (Y/N).",
        ),
        SourceColumn(
            "PULocationID",
            "INT",
            "internal",
            "TLC Taxi Zone where the taximeter was engaged.",
        ),
        SourceColumn(
            "DOLocationID",
            "INT",
            "internal",
            "TLC Taxi Zone where the taximeter was disengaged.",
        ),
        SourceColumn(
            "payment_type",
            "BIGINT",
            "public",
            "Numeric code signifying how the passenger paid for the trip.",
        ),
        SourceColumn(
            "fare_amount",
            "DOUBLE",
            "public",
            "Time-and-distance fare calculated by the meter in USD.",
        ),
        SourceColumn(
            "extra",
            "DOUBLE",
            "public",
            "Miscellaneous extras and surcharges (rush hour and overnight).",
        ),
        SourceColumn("mta_tax", "DOUBLE", "public", "MTA tax automatically triggered by metered rate."),
        SourceColumn("tip_amount", "DOUBLE", "public", "Credit-card tip amount in USD."),
        SourceColumn("tolls_amount", "DOUBLE", "public", "Total amount of all tolls paid in trip."),
        SourceColumn("improvement_surcharge", "DOUBLE", "public", "Improvement surcharge assessed at flag drop."),
        SourceColumn("total_amount", "DOUBLE", "public", "Total amount charged to passengers in USD."),
        SourceColumn("congestion_surcharge", "DOUBLE", "public", "New York State congestion surcharge in USD."),
        SourceColumn("Airport_fee", "DOUBLE", "public", "Pickup fee at LaGuardia and JFK airports in USD."),
    ),
    "fhvhv": (
        SourceColumn(
            "hvfhs_license_num",
            "STRING",
            "internal",
            "TLC license number of the High Volume For-Hire Vehicle business.",
        ),
        SourceColumn(
            "dispatching_base_num",
            "STRING",
            "internal",
            "TLC base license code of the base that dispatched the trip.",
        ),
        SourceColumn(
            "originating_base_num",
            "STRING",
            "internal",
            "TLC base license code of the base that received the original trip request.",
        ),
        SourceColumn(
            "request_datetime",
            "TIMESTAMP",
            "internal",
            "Date and time when the passenger requested to be picked up.",
        ),
        SourceColumn(
            "on_scene_datetime",
            "TIMESTAMP",
            "internal",
            "Date and time when the driver arrived at the pickup location.",
        ),
        SourceColumn("pickup_datetime", "TIMESTAMP", "internal", "Date and time of passenger pickup."),
        SourceColumn("dropoff_datetime", "TIMESTAMP", "internal", "Date and time of passenger dropoff."),
        SourceColumn("PULocationID", "INT", "internal", "TLC Taxi Zone where the trip began."),
        SourceColumn("DOLocationID", "INT", "internal", "TLC Taxi Zone where the trip ended."),
        SourceColumn("trip_miles", "DOUBLE", "public", "Total miles for passenger trip."),
        SourceColumn("trip_time", "BIGINT", "public", "Total time in seconds for passenger trip."),
        SourceColumn("base_passenger_fare", "DOUBLE", "public", "Base passenger fare before tolls, tips, and taxes."),
        SourceColumn("tolls", "DOUBLE", "public", "Total amount of all tolls paid in trip."),
        SourceColumn("bcf", "DOUBLE", "public", "Black Car Fund contribution collected in USD."),
        SourceColumn("sales_tax", "DOUBLE", "public", "New York State sales tax collected in USD."),
        SourceColumn("congestion_surcharge", "DOUBLE", "public", "New York State congestion surcharge in USD."),
        SourceColumn("airport_fee", "DOUBLE", "public", "Airport pickup or dropoff fee in USD."),
        SourceColumn("tips", "DOUBLE", "public", "Total amount of tips received from passenger."),
        SourceColumn(
            "driver_pay",
            "DOUBLE",
            "confidential",
            "Total driver pay excluding tips and tolls (excluded from curated canonical projection).",
        ),
        SourceColumn("shared_request_flag", "STRING", "public", "Whether passenger agreed to a shared/pooled ride."),
        SourceColumn(
            "shared_match_flag",
            "STRING",
            "public",
            "Whether passenger shared the vehicle with another passenger.",
        ),
        SourceColumn(
            "access_a_ride_flag",
            "STRING",
            "public",
            "Whether trip was administered on behalf of MTA Access-A-Ride.",
        ),
        SourceColumn(
            "wav_request_flag",
            "STRING",
            "public",
            "Whether passenger requested a wheelchair-accessible vehicle.",
        ),
        SourceColumn(
            "wav_match_flag",
            "STRING",
            "public",
            "Whether trip occurred in a wheelchair-accessible vehicle.",
        ),
    ),
}

CANONICAL_COLUMNS: tuple[CanonicalColumn, ...] = (
    CanonicalColumn("service", "STRING", "public", "TLC service identifier ('yellow' or 'fhvhv')."),
    CanonicalColumn(
        "pickup_ts",
        "TIMESTAMP",
        "internal",
        "UTC-normalised trip pickup timestamp (quasi-identifying spatiotemporal attribute).",
    ),
    CanonicalColumn(
        "dropoff_ts",
        "TIMESTAMP",
        "internal",
        "UTC-normalised trip dropoff timestamp (quasi-identifying spatiotemporal attribute).",
    ),
    CanonicalColumn(
        "pu_location_id",
        "INT",
        "internal",
        "Pickup TLC Taxi Zone ID (quasi-identifying location attribute).",
    ),
    CanonicalColumn(
        "do_location_id",
        "INT",
        "internal",
        "Dropoff TLC Taxi Zone ID (quasi-identifying location attribute).",
    ),
    CanonicalColumn("trip_distance_mi", "DOUBLE", "public", "Trip distance measured in miles."),
    CanonicalColumn("fare_amount", "DOUBLE", "public", "Base metered or passenger fare in USD."),
    CanonicalColumn("tip_amount", "DOUBLE", "public", "Recorded tip amount in USD."),
    CanonicalColumn("total_amount", "DOUBLE", "public", "Total passenger charge in USD."),
    CanonicalColumn(
        "passenger_count",
        "INT",
        "public",
        "Reported passenger count for yellow taxi trips; NULL for fhvhv.",
    ),
    CanonicalColumn(
        "vendor_code",
        "STRING",
        "internal",
        "VendorID cast to string for yellow; hvfhs_license_num for fhvhv.",
    ),
    CanonicalColumn(
        "payment_type",
        "INT",
        "public",
        "TLC payment type code for yellow taxi trips; NULL for fhvhv.",
    ),
)

CANONICAL_COLUMN_NAMES: tuple[str, ...] = tuple(col.name for col in CANONICAL_COLUMNS)

TRIP_KEY_COLUMNS: tuple[str, ...] = (
    "service",
    "pickup_ts",
    "dropoff_ts",
    "pu_location_id",
    "do_location_id",
    "vendor_code",
    "fare_amount",
    "total_amount",
)

SURROGATE_COLUMNS: tuple[CanonicalColumn, ...] = (
    CanonicalColumn(
        "trip_key",
        "STRING",
        "internal",
        (
            "Deterministic SHA-256 hex digest over '|' -delimited "
            + ", ".join(TRIP_KEY_COLUMNS)
            + " added to accepted and quarantined records."
        ),
    ),
    CanonicalColumn(
        "pickup_date",
        "DATE",
        "internal",
        "Calendar date derived from pickup_ts used to partition curated Parquet output.",
    ),
    CanonicalColumn(
        "rejection_rule",
        "STRING",
        "public",
        "First failing rule_id in declared precedence order attached to quarantined records.",
    ),
)

SERVICE_MAPPINGS: dict[Service, tuple[ColumnMapping, ...]] = {
    "yellow": (
        ColumnMapping("service", "literal", literal_value="yellow", note="Constant 'yellow'"),
        ColumnMapping("pickup_ts", "column", ("tpep_pickup_datetime",), note="Cast to TIMESTAMP"),
        ColumnMapping("dropoff_ts", "column", ("tpep_dropoff_datetime",), note="Cast to TIMESTAMP"),
        ColumnMapping("pu_location_id", "column", ("PULocationID",), note="Cast to INT"),
        ColumnMapping("do_location_id", "column", ("DOLocationID",), note="Cast to INT"),
        ColumnMapping("trip_distance_mi", "column", ("trip_distance",), note="Cast to DOUBLE"),
        ColumnMapping("fare_amount", "column", ("fare_amount",), note="Cast to DOUBLE"),
        ColumnMapping("tip_amount", "column", ("tip_amount",), note="Cast to DOUBLE"),
        ColumnMapping("total_amount", "column", ("total_amount",), note="Cast to DOUBLE"),
        ColumnMapping("passenger_count", "column", ("passenger_count",), note="Cast to INT"),
        ColumnMapping("vendor_code", "column", ("VendorID",), note="VendorID cast to STRING"),
        ColumnMapping("payment_type", "column", ("payment_type",), note="Cast to INT"),
    ),
    "fhvhv": (
        ColumnMapping("service", "literal", literal_value="fhvhv", note="Constant 'fhvhv'"),
        ColumnMapping("pickup_ts", "column", ("pickup_datetime",), note="Cast to TIMESTAMP"),
        ColumnMapping("dropoff_ts", "column", ("dropoff_datetime",), note="Cast to TIMESTAMP"),
        ColumnMapping("pu_location_id", "column", ("PULocationID",), note="Cast to INT"),
        ColumnMapping("do_location_id", "column", ("DOLocationID",), note="Cast to INT"),
        ColumnMapping("trip_distance_mi", "column", ("trip_miles",), note="Cast to DOUBLE"),
        ColumnMapping("fare_amount", "column", ("base_passenger_fare",), note="Cast to DOUBLE"),
        ColumnMapping("tip_amount", "column", ("tips",), note="Cast to DOUBLE"),
        ColumnMapping(
            "total_amount",
            "sum",
            (
                "base_passenger_fare",
                "tolls",
                "bcf",
                "sales_tax",
                "congestion_surcharge",
                "airport_fee",
                "tips",
            ),
            note="Sum of passenger fare, tolls, fees, taxes, and tips when base_passenger_fare is non-null",
        ),
        ColumnMapping("passenger_count", "null", note="Always NULL for fhvhv"),
        ColumnMapping("vendor_code", "column", ("hvfhs_license_num",), note="Cast to STRING"),
        ColumnMapping("payment_type", "null", note="Always NULL for fhvhv"),
    ),
}

RULES: tuple[Rule, ...] = (
    Rule(
        rule_id="pickup_ts_not_null",
        kind="not_null",
        columns=("pickup_ts",),
        description="Pickup timestamp must not be null.",
    ),
    Rule(
        rule_id="dropoff_ts_not_null",
        kind="not_null",
        columns=("dropoff_ts",),
        description="Dropoff timestamp must not be null.",
    ),
    Rule(
        rule_id="dropoff_after_pickup",
        kind="ts_order",
        columns=("pickup_ts", "dropoff_ts"),
        description="Dropoff timestamp must be strictly after pickup timestamp.",
    ),
    Rule(
        rule_id="pickup_in_month",
        kind="in_month",
        columns=("pickup_ts",),
        description="Pickup timestamp must belong to the target file year and month.",
    ),
    Rule(
        rule_id="max_duration_24h",
        kind="max_duration_hours",
        columns=("pickup_ts", "dropoff_ts"),
        max_hours=24.0,
        description="Trip duration must be at most 24 hours.",
    ),
    Rule(
        rule_id="pu_location_id_range",
        kind="num_range",
        columns=("pu_location_id",),
        min_value=1,
        max_value=265,
        description="Pickup location zone ID must be in 1..265.",
    ),
    Rule(
        rule_id="do_location_id_range",
        kind="num_range",
        columns=("do_location_id",),
        min_value=1,
        max_value=265,
        description="Dropoff location zone ID must be in 1..265.",
    ),
    Rule(
        rule_id="trip_distance_mi_range",
        kind="num_range",
        columns=("trip_distance_mi",),
        min_value=0.0,
        max_value=500.0,
        description="Trip distance in miles must be in 0..500.",
    ),
    Rule(
        rule_id="fare_amount_range",
        kind="num_range",
        columns=("fare_amount",),
        min_value=0.0,
        max_value=5000.0,
        description="Base fare amount must be in 0..5000 (negatives rejected).",
    ),
    Rule(
        rule_id="total_amount_non_negative",
        kind="num_range",
        columns=("total_amount",),
        min_value=0.0,
        max_value=None,
        description="Total passenger amount must be >= 0.",
    ),
    Rule(
        rule_id="passenger_count_range",
        kind="num_range",
        columns=("passenger_count",),
        services=("yellow",),
        min_value=0,
        max_value=9,
        allow_null=True,
        description="Passenger count must be in 0..9 when not null (yellow only).",
    ),
    Rule(
        rule_id="payment_type_in_set",
        kind="in_set",
        columns=("payment_type",),
        services=("yellow",),
        allowed_values=(0, 1, 2, 3, 4, 5, 6),
        description="Payment type must be one of {0, 1, 2, 3, 4, 5, 6} (yellow only).",
    ),
    Rule(
        rule_id="yellow_vendor_code_in_set",
        kind="in_set",
        columns=("vendor_code",),
        services=("yellow",),
        allowed_values=("1", "2", "6", "7"),
        description="Yellow vendor code must be one of {'1', '2', '6', '7'}.",
    ),
    Rule(
        rule_id="fhvhv_vendor_code_in_set",
        kind="in_set",
        columns=("vendor_code",),
        services=("fhvhv",),
        allowed_values=("HV0002", "HV0003", "HV0004", "HV0005"),
        description="HVFHV license code must be one of {'HV0002', 'HV0003', 'HV0004', 'HV0005'}.",
    ),
    Rule(
        rule_id="duplicate_trip_key",
        kind="unique_key",
        columns=TRIP_KEY_COLUMNS,
        description="Only the first row per trip_key is accepted; later duplicates are quarantined.",
    ),
)


def _validate_service(service: str) -> Service:
    if service not in SERVICES:
        raise ValueError(f"Unsupported service {service!r}; expected one of {SERVICES}.")
    return service  # type: ignore[return-value]


def columns_for(service: str) -> tuple[SourceColumn, ...]:
    """Return declared source columns for the given service."""
    svc = _validate_service(service)
    return SOURCE_COLUMNS[svc]


def mappings_for(service: str) -> tuple[ColumnMapping, ...]:
    """Return canonical column mappings for the given service."""
    svc = _validate_service(service)
    return SERVICE_MAPPINGS[svc]


def rules_for(service: str) -> tuple[Rule, ...]:
    """Return validation rules applicable to *service* in rejection precedence order."""
    svc = _validate_service(service)
    return tuple(rule for rule in RULES if svc in rule.services)


def rule_ids(service: str | None = None) -> tuple[str, ...]:
    """Return ordered rule IDs across the contract, or for a single service if provided."""
    if service is None:
        return tuple(rule.rule_id for rule in RULES)
    return tuple(rule.rule_id for rule in rules_for(service))


def _format_mapping_expr(mapping: ColumnMapping) -> str:
    if mapping.kind == "literal":
        return f"`'{mapping.literal_value}'`"
    if mapping.kind == "null":
        return "`NULL`"
    if mapping.kind == "column":
        return f"`{mapping.source_columns[0]}`"
    if mapping.kind == "sum":
        joined = " + ".join(f"`{col}`" for col in mapping.source_columns)
        return joined
    raise ValueError(f"Unsupported mapping kind: {mapping.kind}")


def _format_rule_params(rule: Rule) -> str:
    if rule.kind == "not_null":
        return "IS NOT NULL"
    if rule.kind == "ts_order":
        return f"`{rule.columns[1]} > {rule.columns[0]}`"
    if rule.kind == "in_month":
        return "`YEAR(pickup_ts) = year AND MONTH(pickup_ts) = month`"
    if rule.kind == "max_duration_hours":
        return f"`<= {rule.max_hours:g}h`"
    if rule.kind == "num_range":
        low = "-inf" if rule.min_value is None else f"{rule.min_value:g}"
        high = "+inf" if rule.max_value is None else f"{rule.max_value:g}"
        null_note = " (NULL allowed)" if rule.allow_null else ""
        return f"`[{low}, {high}]`{null_note}"
    if rule.kind == "in_set":
        formatted = ", ".join(repr(v) for v in rule.allowed_values)
        null_note = " (NULL allowed)" if rule.allow_null else ""
        return f"`{{{formatted}}}`{null_note}"
    if rule.kind == "unique_key":
        return "`UNIQUE(trip_key)`"
    raise ValueError(f"Unsupported rule kind: {rule.kind}")


def render_data_dictionary() -> str:
    """Render the deterministic Markdown data dictionary from the declared contract."""
    lines: list[str] = [
        "# TrustFlow Data Dictionary — NYC TLC 2024 Trip Contract",
        "",
        "This document is generated automatically from `contract/trip_contract.py`.",
        "Do not edit manually; regenerate with `python -m contract`.",
        "",
        "## Sensitivity Classification",
        "",
        "| Level | Meaning |",
        "| --- | --- |",
        "| `public` | Non-identifying trip metrics, fares, surcharges, and operational flags. |",
        "| `internal` | Quasi-identifying timestamps/locations, vendor/base identifiers, and surrogate keys. |",
        "| `confidential` | Compensation fields such as raw `driver_pay` (not projected into curated tables). |",
        "",
        "## Canonical Trip Schema",
        "",
        "| Column | Spark SQL Type | Sensitivity | Yellow Mapping | HVFHV Mapping | Description |",
        "| --- | --- | --- | --- | --- | --- |",
    ]

    yellow_map = {m.canonical: m for m in SERVICE_MAPPINGS["yellow"]}
    fhvhv_map = {m.canonical: m for m in SERVICE_MAPPINGS["fhvhv"]}

    for col in CANONICAL_COLUMNS:
        y_expr = _format_mapping_expr(yellow_map[col.name])
        f_expr = _format_mapping_expr(fhvhv_map[col.name])
        lines.append(
            f"| `{col.name}` | `{col.spark_type}` | `{col.sensitivity}` | "
            f"{y_expr} | {f_expr} | {col.description} |"
        )

    lines.extend(
        [
            "",
            "## Surrogate and Pipeline Output Columns",
            "",
            "| Column | Spark SQL Type | Sensitivity | Zone | Description |",
            "| --- | --- | --- | --- | --- |",
            (
                f"| `{SURROGATE_COLUMNS[0].name}` | `{SURROGATE_COLUMNS[0].spark_type}` | "
                f"`{SURROGATE_COLUMNS[0].sensitivity}` | `curated` (accepted), `quarantine` (rejected) | "
                f"{SURROGATE_COLUMNS[0].description} |"
            ),
            (
                f"| `{SURROGATE_COLUMNS[1].name}` | `{SURROGATE_COLUMNS[1].spark_type}` | "
                f"`{SURROGATE_COLUMNS[1].sensitivity}` | `curated` (accepted) | "
                f"{SURROGATE_COLUMNS[1].description} |"
            ),
            (
                f"| `{SURROGATE_COLUMNS[2].name}` | `{SURROGATE_COLUMNS[2].spark_type}` | "
                f"`{SURROGATE_COLUMNS[2].sensitivity}` | `quarantine` (rejected) | "
                f"{SURROGATE_COLUMNS[2].description} |"
            ),
            "",
            "### Surrogate Key Specification (`trip_key`)",
            "",
            "`trip_key` is computed with `sha2(concat_ws('|', ...), 256)` over the following canonical columns:",
            "",
        ]
    )

    for idx, col_name in enumerate(TRIP_KEY_COLUMNS, start=1):
        lines.append(f"{idx}. `{col_name}`")

    for service in SERVICES:
        title = "Yellow Taxi (`yellow`)" if service == "yellow" else "High Volume For-Hire Vehicle (`fhvhv`)"
        lines.extend(
            [
                "",
                f"## Source Schema — {title}",
                "",
                "| # | Source Column | Spark SQL Type | Sensitivity | Description |",
                "| --- | --- | --- | --- | --- |",
            ]
        )
        for idx, src in enumerate(SOURCE_COLUMNS[service], start=1):
            lines.append(
                f"| {idx} | `{src.name}` | `{src.spark_type}` | `{src.sensitivity}` | {src.description} |"
            )

    lines.extend(
        [
            "",
            "## Validation Rules (Evaluated in Precedence Order)",
            "",
            "The first failing rule determines `rejection_rule` for quarantined records.",
            "",
            "| Precedence | Rule ID | Kind | Canonical Column(s) | Constraint | Services | Description |",
            "| --- | --- | --- | --- | --- | --- | --- |",
        ]
    )

    for precedence, rule in enumerate(RULES, start=1):
        cols = ", ".join(f"`{c}`" for c in rule.columns)
        svcs = ", ".join(f"`{s}`" for s in rule.services)
        constraint = _format_rule_params(rule)
        lines.append(
            f"| {precedence} | `{rule.rule_id}` | `{rule.kind}` | {cols} | "
            f"{constraint} | {svcs} | {rule.description} |"
        )

    lines.append("")
    return "\n".join(lines)


def write_data_dictionary(output_path: Path = DEFAULT_DICTIONARY_PATH) -> Path:
    """Write the rendered data dictionary Markdown file to *output_path*."""
    target = Path(output_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(render_data_dictionary(), encoding="utf-8", newline="\n")
    return target


def check_data_dictionary(output_path: Path = DEFAULT_DICTIONARY_PATH) -> bool:
    """Return True when *output_path* exists and matches the current rendered contract."""
    target = Path(output_path)
    if not target.is_file():
        return False
    existing = target.read_text(encoding="utf-8")
    return existing == render_data_dictionary()
