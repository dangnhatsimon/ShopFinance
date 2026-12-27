select
    customer_id,
    is_test,
    email_domain,
    email_masked,
    phone_masked,
    email_hash,
    phone_hash,
    full_name_hash,
    created_at,
    updated_at,
    valid_from
from {{ ref('dim_customers_history') }}
where is_current
