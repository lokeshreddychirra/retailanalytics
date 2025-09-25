{{ config(
    materialized='table',
    alias='products',
    tags=['bronze']
) }}

select
    cast(product_id as number) as product_id,
    trim(product_name) as product_name,
    initcap(trim(category)) as category,
    trim(brand) as brand,
    cast(unit_price as number(10,2)) as unit_price,
    cast(cost as number(10,2)) as cost,
    cast(active as boolean) as is_active,
    current_timestamp() as ingested_at,
    'seed.raw_products' as data_source
from {{ ref('raw_products') }}
