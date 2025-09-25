{{ config(
    materialized='table',
    alias='promotions',
    tags=['bronze']
) }}

select
    trim(promotion_id) as promotion_id,
    trim(promotion_name) as promotion_name,
    to_date(start_date) as start_date,
    to_date(end_date) as end_date,
    cast(discount_pct as number(5,4)) as discount_pct,
    initcap(trim(applicable_category)) as applicable_category,
    current_timestamp() as ingested_at,
    'seed.raw_promotions' as data_source
from {{ ref('raw_promotions') }}
