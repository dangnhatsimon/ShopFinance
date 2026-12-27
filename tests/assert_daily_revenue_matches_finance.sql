{{
    config(
        severity='warn',
        store_failures=true
    )
}}

/*
    Reconciliation test comparing warehouse `fct_daily_revenue` against Finance's
    ground-truth extract (`finance_daily_revenue.csv`) for 2018-04-10 to 2018-04-16.

    Configured with `severity='warn'` and `store_failures=true` so known upstream
    CDC gaps (the 4-hour payments CDC outage on 2018-04-13 10:00-14:00 UTC) are
    explicitly logged and persisted for Finance review without blocking downstream jobs.
    In production, promote to `severity='error'` once the Apr 13 backfill is complete.
*/

with warehouse_rev as (

    select
        order_date,
        payment_method,
        order_count,
        amount
    from {{ ref('fct_daily_revenue') }}
    where order_date between date '2018-04-10' and date '2018-04-16'

),

finance_rev as (

    select
        order_date,
        payment_method,
        order_count,
        amount
    from {{ ref('finance_daily_revenue') }}

)

select
    coalesce(w.order_date, f.order_date)                                as order_date,
    coalesce(w.payment_method, f.payment_method)                        as payment_method,
    coalesce(w.order_count, 0)                                          as warehouse_order_count,
    coalesce(f.order_count, 0)                                          as finance_order_count,
    coalesce(w.order_count, 0) - coalesce(f.order_count, 0)             as order_count_diff,
    coalesce(w.amount, cast(0.00 as decimal(18, 2)))                    as warehouse_amount,
    coalesce(f.amount, cast(0.00 as decimal(18, 2)))                    as finance_amount,
    coalesce(w.amount, cast(0.00 as decimal(18, 2)))
        - coalesce(f.amount, cast(0.00 as decimal(18, 2)))              as amount_diff
from warehouse_rev as w
full outer join finance_rev as f
    on w.order_date = f.order_date
   and w.payment_method = f.payment_method
where coalesce(w.order_count, -1) != coalesce(f.order_count, -1)
   or coalesce(w.amount, cast(-999999.99 as decimal(18, 2)))
      != coalesce(f.amount, cast(-999999.99 as decimal(18, 2)))
order by order_date, payment_method
