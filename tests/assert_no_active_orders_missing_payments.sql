{{
    config(
        severity='warn',
        store_failures=true
    )
}}

/*
    Alerts on active (non-deleted) orders that have zero associated payment records.
    Immediately detects upstream payment CDC capture outages (such as the 4-hour
    2018-04-13 10:00-14:00 UTC payments CDC gap affecting 66 active orders).
*/

select
    order_id,
    customer_id,
    order_date,
    created_at,
    order_status,
    is_test_customer
from {{ ref('fct_orders') }}
where total_payment_attempts = 0
