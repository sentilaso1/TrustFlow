select
    cast(payment_type as {{ dbt.type_int() }}) as payment_type,
    cast(payment_type_name as {{ dbt.type_string() }}) as payment_type_name
from {{ ref('payment_type') }}
