{{ config(
    materialized='table',
    alias='inventory_snapshots',
    tags=['bronze']
) }}

select
    cast(snapshot_id as number) as snapshot_id,
    cast(store_id as number) as store_id,
    cast(product_id as number) as product_id,
    to_date(snapshot_date) as snapshot_date,
    cast(on_hand_qty as number) as on_hand_qty,
    cast(on_order_qty as number) as on_order_qty,
    current_timestamp() as ingested_at,
    'seed.raw_inventory_snapshots' as data_source
from {{ ref('raw_inventory_snapshots') }}
