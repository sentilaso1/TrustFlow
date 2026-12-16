-- Portable calendar dimension covering 2019-01-01 through 2030-12-31 inclusive.
-- 2018-12-30 was a Sunday, so datediff('2018-12-30', date_day, 'day') mod 7 yields
-- 0 = Sunday, 1 = Monday, ..., 6 = Saturday identically across PostgreSQL and Redshift.
with digits as (
    select 0 as digit
    union all select 1
    union all select 2
    union all select 3
    union all select 4
    union all select 5
    union all select 6
    union all select 7
    union all select 8
    union all select 9
),

day_offsets as (
    select
        cast(
            (thousands.digit * 1000)
            + (hundreds.digit * 100)
            + (tens.digit * 10)
            + ones.digit
            as {{ dbt.type_int() }}
        ) as day_offset
    from digits as thousands
    cross join digits as hundreds
    cross join digits as tens
    cross join digits as ones
    where thousands.digit <= 4
),

date_spine as (
    select
        cast(
            {{ dbt.dateadd('day', 'day_offset', "cast('2019-01-01' as date)") }}
            as date
        ) as date_day
    from day_offsets
),

enriched as (
    select
        date_day,
        cast(extract(year from date_day) as {{ dbt.type_int() }}) as year,
        cast(extract(month from date_day) as {{ dbt.type_int() }}) as month,
        cast(extract(day from date_day) as {{ dbt.type_int() }}) as day_of_month,
        cast(
            mod(
                cast(
                    {{ dbt.datediff("cast('2018-12-30' as date)", 'date_day', 'day') }}
                    as {{ dbt.type_int() }}
                ),
                7
            )
            as {{ dbt.type_int() }}
        ) as day_of_week,
        cast({{ dbt.date_trunc('month', 'date_day') }} as date) as month_start
    from date_spine
    where date_day <= cast('2030-12-31' as date)
)

select
    date_day,
    year,
    month,
    day_of_month,
    day_of_week,
    case
        when day_of_week in (0, 6) then true
        else false
    end as is_weekend,
    month_start
from enriched
