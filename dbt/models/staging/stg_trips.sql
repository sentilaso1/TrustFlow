with typed as (
    select
        cast(trip_key as {{ dbt.type_string() }}) as trip_key,
        cast(service as {{ dbt.type_string() }}) as service,
        cast(pickup_date as date) as pickup_date,
        cast(pickup_ts as {{ dbt.type_timestamp() }}) as pickup_ts,
        cast(dropoff_ts as {{ dbt.type_timestamp() }}) as dropoff_ts,
        cast(pu_location_id as {{ dbt.type_int() }}) as pu_location_id,
        cast(do_location_id as {{ dbt.type_int() }}) as do_location_id,
        cast(trip_distance_mi as {{ dbt.type_float() }}) as trip_distance_mi,
        cast(fare_amount as {{ dbt.type_float() }}) as fare_amount,
        cast(tip_amount as {{ dbt.type_float() }}) as tip_amount,
        cast(total_amount as {{ dbt.type_float() }}) as total_amount,
        cast(passenger_count as {{ dbt.type_int() }}) as passenger_count,
        cast(vendor_code as {{ dbt.type_string() }}) as vendor_code,
        cast(payment_type as {{ dbt.type_int() }}) as payment_type,
        cast(source_year as {{ dbt.type_int() }}) as source_year,
        cast(source_month as {{ dbt.type_int() }}) as source_month,
        cast(load_run_id as {{ dbt.type_string() }}) as load_run_id,
        cast(loaded_at as {{ dbt.type_timestamp() }}) as loaded_at
    from {{ source('raw', 'trips') }}
)

select
    trip_key,
    service,
    pickup_date,
    pickup_ts,
    dropoff_ts,
    pu_location_id,
    do_location_id,
    trip_distance_mi,
    cast(
        {{ dbt.datediff('pickup_ts', 'dropoff_ts', 'second') }} / 60.0
        as {{ dbt.type_float() }}
    ) as trip_duration_minutes,
    fare_amount,
    tip_amount,
    total_amount,
    passenger_count,
    vendor_code,
    payment_type,
    source_year,
    source_month,
    load_run_id,
    loaded_at
from typed
