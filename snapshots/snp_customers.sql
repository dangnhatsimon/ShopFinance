{% snapshot snp_customers %}

{{
    config(
        target_schema='pii',
        unique_key='customer_id',
        strategy='timestamp',
        updated_at='updated_at',
        invalidate_hard_deletes=True
    )
}}

select
    customer_id,
    first_name,
    last_name,
    email,
    phone,
    created_at,
    updated_at,
    is_test
from {{ ref('stg_customers') }}

{% endsnapshot %}
