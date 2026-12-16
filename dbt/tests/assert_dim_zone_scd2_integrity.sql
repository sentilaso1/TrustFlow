-- Verifies SCD Type 2 structural invariants on dim_zone:
--   1. Every row has a non-empty validity window (valid_from < valid_to).
--   2. Every location_id has strictly one row with is_current = true.
--   3. No two rows for the same location_id have overlapping [valid_from, valid_to) intervals.
with numbered_zones as (
    select
        zone_sk,
        location_id,
        valid_from,
        valid_to,
        is_current,
        row_number() over (
            partition by location_id
            order by valid_from asc, valid_to asc, zone_sk asc
        ) as row_num
    from {{ ref('dim_zone') }}
),

invalid_bounds as (
    select
        location_id,
        'invalid_interval_bounds' as violation
    from numbered_zones
    where valid_from >= valid_to
),

bad_current_count as (
    select
        location_id,
        'current_row_count_not_one' as violation
    from numbered_zones
    group by location_id
    having sum(case when is_current then 1 else 0 end) <> 1
),

overlapping_ranges as (
    select
        a.location_id,
        'overlapping_validity_range' as violation
    from numbered_zones as a
    inner join numbered_zones as b
        on a.location_id = b.location_id
        and a.row_num < b.row_num
        and a.valid_from < b.valid_to
        and b.valid_from < a.valid_to
)

select location_id, violation from invalid_bounds
union all
select location_id, violation from bad_current_count
union all
select location_id, violation from overlapping_ranges
