{%- set source_relation = source('raw', 'cdc_payments') -%}
{%- set source_cols = adapter.get_columns_in_relation(source_relation) | map(attribute='name') | map('lower') | list -%}
{%- set has_gateway = 'gateway' in source_cols -%}

with source as (

    select * from {{ source_relation }}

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

        -- Business columns (NULL on delete events except payment_id)
        cast(id as bigint)                              as payment_id,
        cast(nullif(trim(order_id), '') as bigint)      as order_id,
        lower(nullif(trim(payment_method), ''))         as payment_method,
        cast(nullif(trim(amount), '') as bigint)        as amount_cents,
        cast(cast(nullif(trim(amount), '') as bigint) / 100.0 as decimal(18, 2)) as amount_dollars,
        lower(nullif(trim(status), ''))                 as payment_status,
        cast(nullif(trim(created_at), '') as timestamptz) as created_at,
        cast(nullif(trim(updated_at), '') as timestamptz) as updated_at
        {%- if has_gateway %},
        lower(nullif(trim(gateway), ''))                as payment_gateway
        {%- endif %}

    from source

)

select * from cleaned
