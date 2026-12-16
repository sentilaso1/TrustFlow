-- SCD2 invariants on dim_base, per base_license_number:
--   1. every version has a non-empty window (valid_from < valid_to);
--   2. exactly one current version;
--   3. no two versions overlap;
--   4. consecutive versions are contiguous (previous valid_to = next valid_from).
with versions as (
    select
        base_license_number,
        version_number,
        valid_from,
        valid_to,
        is_current
    from {{ ref('dim_base') }}
),

invalid_bounds as (
    select base_license_number, 'invalid_interval_bounds' as violation
    from versions
    where valid_from >= valid_to
),

bad_current_count as (
    select base_license_number, 'current_row_count_not_one' as violation
    from versions
    group by base_license_number
    having sum(case when is_current then 1 else 0 end) <> 1
),

overlapping_ranges as (
    select a.base_license_number, 'overlapping_validity_range' as violation
    from versions as a
    inner join versions as b
        on a.base_license_number = b.base_license_number
        and a.version_number < b.version_number
        and a.valid_from < b.valid_to
        and b.valid_from < a.valid_to
),

non_contiguous as (
    select a.base_license_number, 'versions_not_contiguous' as violation
    from versions as a
    inner join versions as b
        on a.base_license_number = b.base_license_number
        and b.version_number = a.version_number + 1
    where a.valid_to <> b.valid_from
)

select base_license_number, violation from invalid_bounds
union all
select base_license_number, violation from bad_current_count
union all
select base_license_number, violation from overlapping_ranges
union all
select base_license_number, violation from non_contiguous
