{{ config(
    materialized='table',
    alias='order_items',
    tags=['bronze']
) }}

select
    cast(order_item_id as number) as order_item_id,
    cast(order_id as number) as order_id,
    cast(product_id as number) as product_id,
    cast(quantity as number) as quantity,
    cast(unit_price as number(10,2)) as unit_price,
    current_timestamp() as ingested_at,
    'seed.raw_order_items' as data_source
from {{ ref('raw_order_items') }}
