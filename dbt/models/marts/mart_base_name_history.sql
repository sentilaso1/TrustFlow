-- Human-readable change log: one row per base that has more than one dim_base version,
-- showing the version before the current one, the current one, and the month it took effect.
with version_counts as (
    select
        base_license_number,
        count(*) as version_count
    from {{ ref('dim_base') }}
    group by base_license_number
    having count(*) > 1
)

select
    cur.base_license_number,
    prev.base_name as previous_base_name,
    prev.dba as previous_dba,
    cur.base_name as current_base_name,
    cur.dba as current_dba,
    cur.valid_from as change_month,
    cast(vc.version_count as {{ dbt.type_int() }}) as version_count
from {{ ref('dim_base') }} as cur
inner join version_counts as vc
    on cur.base_license_number = vc.base_license_number
inner join {{ ref('dim_base') }} as prev
    on cur.base_license_number = prev.base_license_number
    and prev.version_number = cur.version_number - 1
where cur.is_current
