/*
    Finance Daily Revenue Mart
    --------------------------
    Matches Finance's definition:
      - Grouped by UTC date of the order's `created_at` and `payment_method`
      - Only payments whose current status is `success`
      - Excludes orders whose current status is `returned`, deleted orders, and orders from test customers
      - `order_count` = distinct orders, `amount` = sum of successful payments in dollars
*/

select
    order_date,
    payment_method,
    count(distinct order_id)                                            as order_count,
    count(distinct payment_id)                                          as payment_count,
    cast(sum(amount_cents) / 100.0 as decimal(18, 2))                   as amount
from {{ ref('fct_payments') }}
where is_revenue_eligible
group by
    order_date,
    payment_method
order by
    order_date,
    payment_method
