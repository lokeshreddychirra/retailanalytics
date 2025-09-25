{{ config(
    materialized='incremental',
    alias='inventory_snapshot',
    unique_key=['store_id','product_id','snapshot_date'],
    incremental_strategy='merge',
    tags=['gold']
) }}

with base as (
    select
        store_id,
        product_id,
        snapshot_date,
        on_hand_qty,
        on_order_qty,
        ingested_at
    from {{ ref('inventory_snapshots_silver') }}
    {% if is_incremental() %}
    where ingested_at > (select coalesce(max(ingested_at), to_timestamp('1900-01-01')) from {{ this }})
    {% endif %}
), dimmed as (
    select
        b.store_id,
        ds.store_sk,
        b.product_id,
        dp.product_sk,
        b.snapshot_date,
        b.on_hand_qty,
        b.on_order_qty,
        dp.unit_price,
        dp.cost,
        b.on_hand_qty * dp.unit_price as inventory_retail_value,
        b.on_hand_qty * dp.cost as inventory_cost_value,
        case
            when b.on_hand_qty + b.on_order_qty < 50 then 'critical'
            when b.on_hand_qty < 100 then 'monitor'
            else 'healthy'
        end as inventory_status,
        b.ingested_at
    from base b
    left join {{ ref('dim_products') }} dp
        on dp.product_id = b.product_id
        and to_timestamp(b.snapshot_date) >= dp.effective_start
        and to_timestamp(b.snapshot_date) < coalesce(dp.effective_end, to_timestamp('9999-12-31'))
    left join {{ ref('dim_stores') }} ds
        on ds.store_id = b.store_id
)
select * from dimmed


