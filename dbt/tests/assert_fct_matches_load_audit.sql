-- Reconciles mart row counts per (service, source_year, source_month) in fct_trips
-- against rows_loaded from the most recent SUCCEEDED audit entry in raw.load_audit.
with ranked_audit as (
    select
        service,
        cast(source_year as {{ dbt.type_int() }}) as source_year,
        cast(source_month as {{ dbt.type_int() }}) as source_month,
        cast(rows_loaded as {{ dbt.type_bigint() }}) as rows_loaded,
        row_number() over (
            partition by service, source_year, source_month
            order by finished_at desc, started_at desc, run_id desc
        ) as rn
    from {{ source('raw', 'load_audit') }}
    where status = 'SUCCEEDED'
      and service in ('yellow', 'fhvhv')
),

latest_succeeded_audit as (
    select
        service,
        source_year,
        source_month,
        rows_loaded
    from ranked_audit
    where rn = 1
),

fct_counts as (
    select
        service,
        cast(source_year as {{ dbt.type_int() }}) as source_year,
        cast(source_month as {{ dbt.type_int() }}) as source_month,
        cast(count(*) as {{ dbt.type_bigint() }}) as fct_row_count
    from {{ ref('fct_trips') }}
    group by
        service,
        source_year,
        source_month
)

select
    coalesce(a.service, f.service) as service,
    coalesce(a.source_year, f.source_year) as source_year,
    coalesce(a.source_month, f.source_month) as source_month,
    a.rows_loaded as expected_rows_loaded,
    coalesce(f.fct_row_count, 0) as actual_fct_rows
from latest_succeeded_audit as a
full outer join fct_counts as f
    on a.service = f.service
    and a.source_year = f.source_year
    and a.source_month = f.source_month
where a.rows_loaded is null
   or coalesce(f.fct_row_count, 0) <> a.rows_loaded
