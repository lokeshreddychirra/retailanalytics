{{ config(
    materialized='incremental',
    alias='inventory_snapshots',
    unique_key=['store_id','product_id','snapshot_date'],
    incremental_strategy='merge',
    tags=['silver']
) }}

with source as (
    select
        store_id,
        product_id,
        snapshot_date,
        on_hand_qty,
        on_order_qty,
        ingested_at
    from {{ ref('bronze_inventory_snapshots') }}
    {% if is_incremental() %}
    where ingested_at > (select coalesce(max(ingested_at), to_timestamp('1900-01-01')) from {{ this }})
    {% endif %}
), ranked as (
    select
        *,
        row_number() over (
            partition by store_id, product_id, snapshot_date
            order by ingested_at desc
        ) as row_num
    from source
)
select
    store_id,
    product_id,
    snapshot_date,
    on_hand_qty,
    on_order_qty,
    ingested_at
from ranked
where row_num = 1
