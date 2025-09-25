{{ config(
    materialized='table',
    alias='orders',
    tags=['bronze']
) }}

select
    cast(order_id as number) as order_id,
    cast(customer_id as number) as customer_id,
    cast(store_id as number) as store_id,
    to_date(order_date) as order_date,
    nullif(trim(promotion_id), '') as promotion_id,
    lower(trim(order_status)) as order_status,
    current_timestamp() as ingested_at,
    'seed.raw_orders' as data_source
from {{ ref('raw_orders') }}
