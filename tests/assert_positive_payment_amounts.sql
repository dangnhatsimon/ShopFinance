{{
    config(
        severity='warn',
        store_failures=true
    )
}}

/*
    Alerts on non-positive successful payments (<= $0).
    Catches payment_id=2186 (-$39.00 apple_pay on 2018-04-14) and three $0 legacy seed payments.
    Severity is `warn` because Finance includes these in its app-DB revenue total.
*/

select
    payment_id,
    order_id,
    order_date,
    payment_method,
    payment_status,
    amount_cents,
    amount_dollars
from {{ ref('fct_payments') }}
where payment_status = 'success'
  and amount_cents <= 0
