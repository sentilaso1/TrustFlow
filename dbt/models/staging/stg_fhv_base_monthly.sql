-- Typed, trimmed view over the monthly FHV base filings.
-- month_start is built from report_year/report_month with string functions that exist on both
-- PostgreSQL and Redshift (no make_date / date_from_parts): 'YYYY-MM-01' cast to date.
with typed as (
    select
        cast(base_license_number as {{ dbt.type_string() }}) as base_license_number,
        cast(base_name as {{ dbt.type_string() }}) as base_name,
        cast(dba as {{ dbt.type_string() }}) as dba,
        cast(report_year as {{ dbt.type_int() }}) as report_year,
        cast(report_month as {{ dbt.type_int() }}) as report_month,
        cast(total_dispatched_trips as {{ dbt.type_bigint() }}) as total_dispatched_trips,
        cast(total_dispatched_shared_trips as {{ dbt.type_bigint() }}) as total_dispatched_shared_trips,
        cast(unique_dispatched_vehicles as {{ dbt.type_int() }}) as unique_dispatched_vehicles,
        cast(load_run_id as {{ dbt.type_string() }}) as load_run_id,
        cast(loaded_at as {{ dbt.type_timestamp() }}) as loaded_at
    from {{ source('raw', 'fhv_base_monthly') }}
)

select
    trim(base_license_number) as base_license_number,
    nullif(trim(base_name), '') as base_name,
    nullif(trim(dba), '') as dba,
    report_year,
    report_month,
    cast(
        {{ dbt.concat([
            "cast(report_year as " ~ dbt.type_string() ~ ")",
            "'-'",
            dbt.right(dbt.concat(["'0'", "cast(report_month as " ~ dbt.type_string() ~ ")"]), 2),
            "'-01'"
        ]) }}
        as date
    ) as month_start,
    total_dispatched_trips,
    total_dispatched_shared_trips,
    unique_dispatched_vehicles,
    load_run_id,
    loaded_at
from typed
