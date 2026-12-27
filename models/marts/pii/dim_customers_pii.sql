select
    customer_id,
    first_name,
    last_name,
    email,
    phone,
    is_test,
    created_at,
    updated_at,
    dbt_valid_from                      as valid_from
from {{ ref('snp_customers') }}
where dbt_valid_to is null
