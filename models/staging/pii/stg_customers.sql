with source as (

    select * from {{ source('raw', 'customers') }}

),

cleaned as (

    select
        cast(id as bigint)                              as customer_id,
        nullif(trim(first_name), '')                    as first_name,
        nullif(trim(last_name), '')                     as last_name,
        lower(nullif(trim(email), ''))                  as email,
        nullif(trim(phone), '')                         as phone,
        cast(created_at as timestamptz)                 as created_at,
        cast(updated_at as timestamptz)                 as updated_at,
        cast(lower(trim(is_test)) as boolean)           as is_test

    from source

)

select * from cleaned
