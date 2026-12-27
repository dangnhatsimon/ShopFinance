{%- set int_payments_rel = ref('int_payments_current') -%}
{%- set int_payment_cols = adapter.get_columns_in_relation(int_payments_rel) | map(attribute='name') | map('lower') | list -%}
{%- set has_gateway = 'payment_gateway' in int_payment_cols -%}

with active_payments as (

    select *
    from {{ int_payments_rel }}
    where not is_deleted

),

orders as (

    select
        order_id,
        customer_id,
        order_status,
        created_at                                                      as order_created_at,
        cast((created_at at time zone 'UTC') as date)                   as order_date,
        is_deleted                                                      as is_order_deleted
    from {{ ref('int_orders_current') }}

),

customers as (

    select
        customer_id,
        is_test
    from {{ ref('dim_customers') }}

)

select
    p.payment_id,
    p.order_id,
    o.customer_id,
    o.order_date,
    o.order_created_at,
    o.order_status,
    coalesce(o.is_order_deleted, false)                                 as is_order_deleted,
    coalesce(c.is_test, false)                                          as is_test_customer,
    p.payment_method,
    p.payment_status,
    p.amount_cents,
    p.amount_dollars,
    p.created_at,
    p.updated_at,
    (
        p.payment_status = 'success'
        and o.order_id is not null
        and not coalesce(o.is_order_deleted, false)
        and o.order_status != 'returned'
        and not coalesce(c.is_test, false)
    )                                                                   as is_revenue_eligible,
    p.last_lsn,
    p.last_source_ts,
    p.last_ingested_at
    {%- if has_gateway %},
    p.payment_gateway
    {%- endif %}
from active_payments as p
left join orders as o
    on p.order_id = o.order_id
left join customers as c
    on o.customer_id = c.customer_id
