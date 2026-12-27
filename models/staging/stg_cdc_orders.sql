with source as (

    select * from {{ source('raw', 'cdc_orders') }}

),

cleaned as (

    select
        -- CDC metadata
        trim(event_id)                                  as event_id,
        cast(kafka_offset as bigint)                    as kafka_offset,
        lower(trim(op))                                 as cdc_op,
        cast(lsn as bigint)                             as lsn,
        cast(source_ts as timestamptz)                  as source_ts,
        cast(ingested_at as timestamptz)                as ingested_at,

        -- Business columns (NULL on delete events except order_id)
        cast(id as bigint)                              as order_id,
        cast(nullif(trim(user_id), '') as bigint)       as customer_id,
        lower(nullif(trim(status), ''))                 as order_status,
        cast(nullif(trim(created_at), '') as timestamptz) as created_at,
        cast(nullif(trim(updated_at), '') as timestamptz) as updated_at

    from source

)

select * from cleaned
