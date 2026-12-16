with aggregated as (
    select
        f.pickup_date,
        f.service,
        coalesce(z.borough, 'Unknown') as pu_borough,
        coalesce(z.zone_name, 'Unknown') as pu_zone_name,
        cast(count(*) as {{ dbt.type_bigint() }}) as trip_count,
        cast(sum(f.total_amount) as {{ dbt.type_float() }}) as total_revenue,
        cast(avg(f.fare_amount) as {{ dbt.type_float() }}) as avg_fare_amount,
        cast(avg(f.trip_duration_minutes) as {{ dbt.type_float() }}) as avg_trip_duration_minutes
    from {{ ref('fct_trips') }} as f
    inner join {{ ref('dim_zone') }} as z
        on f.pu_zone_sk = z.zone_sk
    group by
        f.pickup_date,
        f.service,
        coalesce(z.borough, 'Unknown'),
        coalesce(z.zone_name, 'Unknown')
)

select
    {{ dbt.hash(dbt.concat([
        "cast(pickup_date as " ~ dbt.type_string() ~ ")",
        "'||'",
        "cast(service as " ~ dbt.type_string() ~ ")",
        "'||'",
        "cast(pu_borough as " ~ dbt.type_string() ~ ")",
        "'||'",
        "cast(pu_zone_name as " ~ dbt.type_string() ~ ")"
    ])) }} as daily_zone_sk,
    pickup_date,
    service,
    pu_borough,
    pu_zone_name,
    trip_count,
    total_revenue,
    avg_fare_amount,
    avg_trip_duration_minutes
from aggregated
