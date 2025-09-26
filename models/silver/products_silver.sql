{{ config(
    materialized='incremental',
    alias='products',
    unique_key='product_id',
    incremental_strategy='merge',
    tags=['silver']
) }}

with source as (
    select
        product_id,
        product_name,
        category,
        brand,
        unit_price,
        cost,
        is_active,
        ingested_at
    from {{ ref('bronze_products') }}
    {% if is_incremental() %}
    where ingested_at > (select coalesce(max(ingested_at), to_timestamp('1900-01-01')) from {{ this }})
    {% endif %}
), ranked as (
    select
        *,
        row_number() over (partition by product_id order by ingested_at desc) as row_num
    from source
)
select
    product_id,
    product_name,
    category,
    brand,
    unit_price,
    cost,
    is_active,
    ingested_at
from ranked
where row_num = 1
