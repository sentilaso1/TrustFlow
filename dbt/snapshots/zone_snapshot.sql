{% snapshot zone_snapshot %}

{{
    config(
        target_schema='snapshots',
        unique_key='location_id',
        strategy='check',
        check_cols=['borough', 'zone_name', 'service_zone']
    )
}}

select
    cast(locationid as {{ dbt.type_int() }}) as location_id,
    cast(borough as {{ dbt.type_string() }}) as borough,
    cast(zone as {{ dbt.type_string() }}) as zone_name,
    cast(service_zone as {{ dbt.type_string() }}) as service_zone
from {{ ref('taxi_zone_lookup') }}

{% endsnapshot %}
