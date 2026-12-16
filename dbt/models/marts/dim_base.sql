-- SCD Type 2 for-hire base dimension derived in SQL from the monthly filings.
-- Gaps-and-islands: a row starts a new version when its (base_name, dba) differs from the same
-- base's previous filing (lag); a running sum of those flags numbers the versions. Months a base
-- did not file are simply absent, so a gap followed by identical attributes stays one version.
with monthly as (
    select
        base_license_number,
        base_name,
        dba,
        month_start
    from {{ ref('stg_fhv_base_monthly') }}
),

lagged as (
    select
        base_license_number,
        base_name,
        dba,
        month_start,
        lag(month_start) over (partition by base_license_number order by month_start) as prev_month_start,
        lag(base_name) over (partition by base_license_number order by month_start) as prev_base_name,
        lag(dba) over (partition by base_license_number order by month_start) as prev_dba
    from monthly
),

flagged as (
    select
        base_license_number,
        base_name,
        dba,
        month_start,
        case
            when prev_month_start is null then 1
            when coalesce(base_name, '') <> coalesce(prev_base_name, '') then 1
            when coalesce(dba, '') <> coalesce(prev_dba, '') then 1
            when (case when base_name is null then 1 else 0 end)
                <> (case when prev_base_name is null then 1 else 0 end) then 1
            when (case when dba is null then 1 else 0 end)
                <> (case when prev_dba is null then 1 else 0 end) then 1
            else 0
        end as is_new_version
    from lagged
),

numbered as (
    select
        base_license_number,
        base_name,
        dba,
        month_start,
        sum(is_new_version) over (
            partition by base_license_number
            order by month_start
            rows between unbounded preceding and current row
        ) as version_number
    from flagged
),

versions as (
    select
        base_license_number,
        version_number,
        base_name,
        dba,
        min(month_start) as valid_from
    from numbered
    group by
        base_license_number,
        version_number,
        base_name,
        dba
),

bounded as (
    select
        base_license_number,
        version_number,
        base_name,
        dba,
        valid_from,
        lead(valid_from) over (
            partition by base_license_number
            order by version_number
        ) as next_valid_from
    from versions
)

select
    {{ dbt.hash(dbt.concat([
        "base_license_number",
        "'||'",
        "cast(valid_from as " ~ dbt.type_string() ~ ")"
    ])) }} as base_sk,
    base_license_number,
    base_name,
    dba,
    cast(version_number as {{ dbt.type_int() }}) as version_number,
    valid_from,
    coalesce(next_valid_from, cast('9999-12-31' as date)) as valid_to,
    case when next_valid_from is null then true else false end as is_current
from bounded
