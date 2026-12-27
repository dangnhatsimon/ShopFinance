with active_orders as (

    select *
    from {{ ref('int_orders_current') }}
    where not is_deleted

),

customers as (

    select
        customer_id,
        is_test
    from {{ ref('dim_customers') }}

),

order_payments as (

    select
        order_id,
        count(*)                                                        as total_payment_attempts,
        count(*) filter (where payment_status = 'success')              as successful_payment_count,
        coalesce(sum(amount_cents) filter (where payment_status = 'success'), 0) as successful_payment_amount_cents,
        cast(
            coalesce(sum(amount_cents) filter (where payment_status = 'success'), 0) / 100.0
            as decimal(18, 2)
        )                                                               as successful_payment_amount_dollars
    from {{ ref('int_payments_current') }}
    where not is_deleted
    group by 1

)

select
    o.order_id,
    o.customer_id,
    o.order_status,
    -- Explicitly convert TIMESTAMPTZ to UTC before extracting DATE so results
    -- are independent of the local DuckDB / OS session timezone.
    cast((o.created_at at time zone 'UTC') as date)                     as order_date,
    o.created_at,
    o.updated_at,
    (c.customer_id is not null)                                         as has_known_customer,
    coalesce(c.is_test, false)                                          as is_test_customer,
    (o.order_status != 'returned' and not coalesce(c.is_test, false))   as is_revenue_eligible,
    coalesce(p.total_payment_attempts, 0)                               as total_payment_attempts,
    coalesce(p.successful_payment_count, 0)                             as successful_payment_count,
    (coalesce(p.successful_payment_count, 0) > 0)                       as has_successful_payment,
    coalesce(p.successful_payment_amount_cents, 0)                      as successful_payment_amount_cents,
    coalesce(p.successful_payment_amount_dollars, cast(0.00 as decimal(18, 2))) as successful_payment_amount_dollars,
    o.last_lsn,
    o.last_source_ts,
    o.last_ingested_at
from active_orders as o
-- LEFT JOIN preserves orders whose customer_id is missing from customers.csv (e.g., 900, 901, 902),
-- matching Finance's app-database revenue calculation.
left join customers as c
    on o.customer_id = c.customer_id
left join order_payments as p
    on o.order_id = p.order_id
