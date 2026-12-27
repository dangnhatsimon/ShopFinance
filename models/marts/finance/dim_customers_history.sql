select
    dbt_scd_id                                              as customer_version_sk,
    customer_id,
    is_test,
    {{ extract_email_domain('email') }}                     as email_domain,
    {{ mask_email('email') }}                               as email_masked,
    {{ mask_phone('phone') }}                               as phone_masked,
    {{ hash_pii('email') }}                                 as email_hash,
    {{ hash_pii('phone') }}                                 as phone_hash,
    {{ hash_pii("coalesce(first_name, '') || ' ' || coalesce(last_name, '')") }} as full_name_hash,
    created_at,
    updated_at,
    dbt_valid_from                                          as valid_from,
    dbt_valid_to                                            as valid_to,
    (dbt_valid_to is null)                                  as is_current
from {{ ref('snp_customers') }}
