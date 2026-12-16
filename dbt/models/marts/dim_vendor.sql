select
    {{ dbt.hash(dbt.concat([
        "cast(service as " ~ dbt.type_string() ~ ")",
        "'||'",
        "cast(vendor_code as " ~ dbt.type_string() ~ ")"
    ])) }} as vendor_sk,
    cast(service as {{ dbt.type_string() }}) as service,
    cast(vendor_code as {{ dbt.type_string() }}) as vendor_code,
    cast(vendor_name as {{ dbt.type_string() }}) as vendor_name
from {{ ref('vendor') }}
