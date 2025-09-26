{{ config(
    materialized='incremental',
    alias='promotions',
    unique_key='promotion_id',
    incremental_strategy='merge',
    tags=['silver']
) }}

with source as (
    select
        promotion_id,
        promotion_name,
        start_date,
        end_date,
        discount_pct,
        applicable_category,
        ingested_at
    from {{ ref('bronze_promotions') }}
    {% if is_incremental() %}
    where ingested_at > (select coalesce(max(ingested_at), to_timestamp('1900-01-01')) from {{ this }})
    {% endif %}
), ranked as (
    select
        *,
        row_number() over (partition by promotion_id order by ingested_at desc) as row_num
    from source
)
select
    promotion_id,
    promotion_name,
    start_date,
    end_date,
    discount_pct,
    applicable_category,
    ingested_at
from ranked
where row_num = 1
