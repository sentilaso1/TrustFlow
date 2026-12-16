{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key=['service', 'source_year', 'source_month'],
        on_schema_change='fail'
    )
}}
{% if target.type == 'redshift' %}
{{
    config(
        dist='trip_key',
        sort=['service', 'pickup_date']
    )
}}
{% endif %}

with base_trips as (
    select *
    from {{ ref('stg_trips') }}
),

{% if is_incremental() %}
watermark as (
    select
        coalesce(
            max(loaded_at),
            cast('1900-01-01' as {{ dbt.type_timestamp() }})
        ) as max_loaded_at
    from {{ this }}
),

changed_months as (
    select
        bt.service,
        bt.source_year,
        bt.source_month
    from base_trips as bt
    cross join watermark as wm
    group by
        bt.service,
        bt.source_year,
        bt.source_month,
        wm.max_loaded_at
    having max(bt.loaded_at) > wm.max_loaded_at
),
{% endif %}

filtered_trips as (
    select bt.*
    from base_trips as bt
    {% if is_incremental() %}
    inner join changed_months as cm
        on bt.service = cm.service
        and bt.source_year = cm.source_year
        and bt.source_month = cm.source_month
    {% endif %}
)

select
    t.trip_key,
    t.service,
    t.source_year,
    t.source_month,
    t.pickup_date,
    t.pickup_ts,
    t.dropoff_ts,
    pu_zone.zone_sk as pu_zone_sk,
    do_zone.zone_sk as do_zone_sk,
    v.vendor_sk,
    t.payment_type,
    t.trip_distance_mi,
    t.trip_duration_minutes,
    t.fare_amount,
    t.tip_amount,
    t.total_amount,
    t.passenger_count,
    t.load_run_id,
    t.loaded_at
from filtered_trips as t
left join {{ ref('dim_zone') }} as pu_zone
    on t.pu_location_id = pu_zone.location_id
    and t.pickup_ts >= pu_zone.valid_from
    and t.pickup_ts < pu_zone.valid_to
left join {{ ref('dim_zone') }} as do_zone
    on t.do_location_id = do_zone.location_id
    and t.pickup_ts >= do_zone.valid_from
    and t.pickup_ts < do_zone.valid_to
left join {{ ref('dim_vendor') }} as v
    on t.service = v.service
    and t.vendor_code = v.vendor_code
