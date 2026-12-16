select
    cast(location_id as {{ dbt.type_int() }}) as location_id,
    cast(borough as {{ dbt.type_string() }}) as borough,
    cast(zone_name as {{ dbt.type_string() }}) as zone_name,
    cast(service_zone as {{ dbt.type_string() }}) as service_zone,
    cast(dbt_scd_id as {{ dbt.type_string() }}) as dbt_scd_id,
    cast(dbt_updated_at as {{ dbt.type_timestamp() }}) as dbt_updated_at,
    cast(dbt_valid_from as {{ dbt.type_timestamp() }}) as dbt_valid_from,
    cast(dbt_valid_to as {{ dbt.type_timestamp() }}) as dbt_valid_to
from {{ ref('zone_snapshot') }}
