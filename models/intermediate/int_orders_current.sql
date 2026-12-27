{{
    config(
        materialized='incremental',
        unique_key='order_id',
        incremental_strategy='merge',
        on_schema_change='append_new_columns'
    )
}}

with incoming_events as (

    select
        order_id,
        customer_id,
        order_status,
        created_at,
        updated_at,
        cdc_op,
        lsn,
        event_id,
        kafka_offset,
        source_ts,
        ingested_at
    from {{ ref('stg_cdc_orders') }}
    {% if is_incremental() %}
    -- Watermark on warehouse arrival time (ingested_at), NOT source_ts or lsn,
    -- because late-arriving CDC events in newer batches can carry older source_ts and lsn values.
    where ingested_at >= (
        select coalesce(max(last_ingested_at), timestamptz '1900-01-01 00:00:00+00')
        from {{ this }}
    )
    {% endif %}

),

deduped_incoming as (

    -- Collapse incoming batch to the single latest event per order_id using PostgreSQL LSN.
    -- Tie-breaker (ingested_at ASC, kafka_offset ASC) picks the first delivery of duplicate
    -- event_ids, guaranteeing exact parity with a full refresh.
    select
        order_id,
        customer_id,
        order_status,
        created_at,
        updated_at,
        (cdc_op = 'd')                                  as is_deleted,
        case when cdc_op = 'd' then source_ts end       as deleted_at,
        cdc_op                                          as last_cdc_op,
        lsn                                             as last_lsn,
        event_id                                        as last_event_id,
        source_ts                                       as last_source_ts,
        ingested_at                                     as last_ingested_at
    from incoming_events
    qualify row_number() over (
        partition by order_id
        order by lsn desc, ingested_at asc, kafka_offset asc
    ) = 1

)

{% if is_incremental() %}

-- Guard against out-of-order late arrivals with a lower (or equal) LSN than the persisted row.
-- Retaining soft-deleted rows as tombstones (is_deleted = true, last_lsn preserved) ensures
-- late-arriving updates can never resurrect a deleted order.
select incoming.*
from deduped_incoming as incoming
left join {{ this }} as existing
    on incoming.order_id = existing.order_id
where existing.order_id is null
   or incoming.last_lsn > existing.last_lsn

{% else %}

select * from deduped_incoming

{% endif %}
