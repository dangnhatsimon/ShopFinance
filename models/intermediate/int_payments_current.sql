{{
    config(
        materialized='incremental',
        unique_key='payment_id',
        incremental_strategy='merge',
        on_schema_change='append_new_columns'
    )
}}

{%- set stg_relation = ref('stg_cdc_payments') -%}
{%- set stg_cols = adapter.get_columns_in_relation(stg_relation) | map(attribute='name') | map('lower') | list -%}
{%- set has_gateway = 'payment_gateway' in stg_cols -%}

with incoming_events as (

    select
        payment_id,
        order_id,
        payment_method,
        amount_cents,
        amount_dollars,
        payment_status,
        created_at,
        updated_at,
        {%- if has_gateway %}
        payment_gateway,
        {%- endif %}
        cdc_op,
        lsn,
        event_id,
        kafka_offset,
        source_ts,
        ingested_at
    from {{ stg_relation }}
    {% if is_incremental() %}
    -- Watermark on warehouse arrival time (ingested_at), NOT source_ts or lsn,
    -- to safely capture late-arriving events across batches.
    where ingested_at >= (
        select coalesce(max(last_ingested_at), timestamptz '1900-01-01 00:00:00+00')
        from {{ this }}
    )
    {% endif %}

),

deduped_incoming as (

    select
        payment_id,
        order_id,
        payment_method,
        amount_cents,
        amount_dollars,
        payment_status,
        created_at,
        updated_at,
        (cdc_op = 'd')                                  as is_deleted,
        case when cdc_op = 'd' then source_ts end       as deleted_at,
        cdc_op                                          as last_cdc_op,
        lsn                                             as last_lsn,
        event_id                                        as last_event_id,
        source_ts                                       as last_source_ts,
        ingested_at                                     as last_ingested_at
        {%- if has_gateway %},
        payment_gateway
        {%- endif %}
    from incoming_events
    qualify row_number() over (
        partition by payment_id
        order by lsn desc, ingested_at asc, kafka_offset asc
    ) = 1

)

{% if is_incremental() %}

-- Guard against out-of-order late arrivals with a lower (or equal) LSN than the persisted row.
-- When Batch 2 introduces `payment_gateway`, dbt's `on_schema_change='append_new_columns'`
-- adds the column to the target table (NULL for untouched Batch 1 rows), matching full refresh.
select incoming.*
from deduped_incoming as incoming
left join {{ this }} as existing
    on incoming.payment_id = existing.payment_id
where existing.payment_id is null
   or incoming.last_lsn > existing.last_lsn

{% else %}

select * from deduped_incoming

{% endif %}
