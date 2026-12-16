-- Grain of fct_base_monthly_activity is (base_license_number, month_start): no duplicates allowed.
select
    base_license_number,
    month_start,
    count(*) as row_count
from {{ ref('fct_base_monthly_activity') }}
group by
    base_license_number,
    month_start
having count(*) > 1
