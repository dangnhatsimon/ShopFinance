/*
    Accounting Reconciliation Test
    ------------------------------
    Verifies that the total dollar amount in `fct_daily_revenue` matches the exact sum
    of revenue-eligible payments in `fct_payments` (no fan-out, no dropped rows,
    no leakage of returned/deleted/test-customer orders).
*/

with mart_total as (

    select coalesce(sum(amount), cast(0.00 as decimal(18, 2))) as total_amount
    from {{ ref('fct_daily_revenue') }}

),

payment_total as (

    select
        cast(coalesce(sum(amount_cents), 0) / 100.0 as decimal(18, 2)) as total_amount
    from {{ ref('fct_payments') }}
    where is_revenue_eligible

)

select
    m.total_amount as mart_total_amount,
    p.total_amount as eligible_payment_total_amount,
    m.total_amount - p.total_amount as diff
from mart_total as m
cross join payment_total as p
where m.total_amount != p.total_amount
