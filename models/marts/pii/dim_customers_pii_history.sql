select
    dbt_scd_id                          as customer_version_sk,
    customer_id,
    first_name,
    last_name,
    email,
    phone,
    is_test,
    created_at,
    updated_at,
    dbt_valid_from                      as valid_from,
    dbt_valid_to                        as valid_to,
    (dbt_valid_to is null)              as is_current
from {{ ref('snp_customers') }}
