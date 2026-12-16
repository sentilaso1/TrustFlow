-- One row per base per filing month, joined as-of to the dim_base version in force that month.
select
    d.base_sk,
    s.base_license_number,
    s.month_start,
    s.report_year,
    s.report_month,
    s.total_dispatched_trips,
    s.total_dispatched_shared_trips,
    s.unique_dispatched_vehicles,
    case
        when s.unique_dispatched_vehicles is null or s.unique_dispatched_vehicles = 0 then null
        else cast(s.total_dispatched_trips as {{ dbt.type_float() }})
            / cast(s.unique_dispatched_vehicles as {{ dbt.type_float() }})
    end as trips_per_vehicle
from {{ ref('stg_fhv_base_monthly') }} as s
left join {{ ref('dim_base') }} as d
    on s.base_license_number = d.base_license_number
    and s.month_start >= d.valid_from
    and s.month_start < d.valid_to
