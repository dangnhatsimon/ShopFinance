/*
    SCD Type 2 Integrity Test for `dim_customers_history`
    -----------------------------------------------------
    Verifies:
      1. Every customer has exactly one `is_current = true` row.
      2. Closed versions have `valid_from < valid_to`.
      3. No two versions for the same customer have overlapping [valid_from, valid_to) windows.
*/

with history as (

    select * from {{ ref('dim_customers_history') }}

),

current_row_violations as (

    select
        customer_id,
        'expected_exactly_one_current_row' as violation_type
    from history
    group by customer_id
    having count(*) filter (where is_current) != 1

),

invalid_bounds as (

    select
        customer_id,
        'valid_from_gte_valid_to' as violation_type
    from history
    where valid_to is not null
      and valid_from >= valid_to

),

ordered as (

    select
        customer_id,
        valid_from,
        valid_to,
        lead(valid_from) over (partition by customer_id order by valid_from) as next_valid_from
    from history

),

overlapping_windows as (

    select
        customer_id,
        'overlapping_validity_window' as violation_type
    from ordered
    where next_valid_from is not null
      and (valid_to is null or valid_to > next_valid_from)

)

select * from current_row_violations
union all
select * from invalid_bounds
union all
select * from overlapping_windows
