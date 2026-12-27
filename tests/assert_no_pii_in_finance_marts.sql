{{
    config(
        static_analysis='off'
    )
}}

/*
    PII Governance Audit Test
    -------------------------
    Fails the build if any raw PII column (`first_name`, `last_name`, `email`, `phone`)
    is accidentally exposed in any table or view inside the general-access `marts` schema.
*/

-- Depend on Finance marts so this audit runs after they are built
-- depends_on: {{ ref('dim_customers') }}
-- depends_on: {{ ref('dim_customers_history') }}
-- depends_on: {{ ref('fct_orders') }}
-- depends_on: {{ ref('fct_payments') }}
-- depends_on: {{ ref('fct_daily_revenue') }}

select
    table_schema,
    table_name,
    column_name
from information_schema.columns
where lower(table_schema) = 'marts'
  and lower(column_name) in ('first_name', 'last_name', 'full_name', 'email', 'phone')
