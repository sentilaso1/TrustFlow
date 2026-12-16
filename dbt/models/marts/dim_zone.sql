-- SCD Type 2 taxi zone dimension.
-- The earliest snapshot version per location_id has valid_from backdated to 1900-01-01
-- because the snapshot runs after historical trips occurred; backdating the initial
-- version guarantees historical pickup timestamps match via [valid_from, valid_to).
with ranked_zones as (
    select
        location_id,
        borough,
        zone_name,
        service_zone,
        dbt_valid_from,
        dbt_valid_to,
        row_number() over (
            partition by location_id
            order by dbt_valid_from asc
        ) as version_number
    from {{ ref('stg_zones') }}
)

select
    {{ dbt.hash(dbt.concat([
        "cast(location_id as " ~ dbt.type_string() ~ ")",
        "'||'",
        "cast(dbt_valid_from as " ~ dbt.type_string() ~ ")"
    ])) }} as zone_sk,
    location_id,
    borough,
    zone_name,
    service_zone,
    case
        when version_number = 1
            then cast('1900-01-01' as {{ dbt.type_timestamp() }})
        else dbt_valid_from
    end as valid_from,
    coalesce(
        dbt_valid_to,
        cast('9999-12-31' as {{ dbt.type_timestamp() }})
    ) as valid_to,
    case
        when dbt_valid_to is null then true
        else false
    end as is_current
from ranked_zones
