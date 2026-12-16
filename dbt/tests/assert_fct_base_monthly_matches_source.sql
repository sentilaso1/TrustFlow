-- fct_base_monthly_activity must neither drop nor duplicate filings: row count and total trips
-- must equal the staging view.
with src as (
    select
        count(*) as row_count,
        coalesce(sum(total_dispatched_trips), 0) as trips
    from {{ ref('stg_fhv_base_monthly') }}
),

fct as (
    select
        count(*) as row_count,
        coalesce(sum(total_dispatched_trips), 0) as trips
    from {{ ref('fct_base_monthly_activity') }}
)

select
    src.row_count as source_rows,
    fct.row_count as fct_rows,
    src.trips as source_trips,
    fct.trips as fct_trips
from src
cross join fct
where src.row_count <> fct.row_count
   or src.trips <> fct.trips
