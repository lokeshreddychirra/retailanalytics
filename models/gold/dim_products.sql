{{ config(
    materialized='incremental',
    alias='dim_products',
    unique_key=['product_id','effective_start'],
    incremental_strategy='merge',
    tags=['gold']
) }}

with category_promos as (
    select
        applicable_category as category,
        max(discount_pct) as max_discount_pct
    from {{ ref('promotions_staging') }}
    group by 1
), source as (
    select
        p.product_id,
        p.product_name,
        p.category,
        p.brand,
        p.unit_price,
        p.cost,
        p.is_active,
        p.ingested_at,
        coalesce(cp.max_discount_pct, 0) as max_category_discount_pct,
        p.unit_price - p.cost as unit_margin,
        case when p.unit_price = 0 then null else (p.unit_price - p.cost) / p.unit_price end as margin_pct
    from {{ ref('products_staging') }} p
    left join category_promos cp on cp.category = p.category
), prepared as (
    select
        product_id,
        product_name,
        category,
        brand,
        unit_price,
        cost,
        is_active,
        max_category_discount_pct,
        unit_margin,
        margin_pct,
        date_trunc('second', ingested_at) as ingested_ts,
        to_varchar(md5(coalesce(product_name, '') || '|' || coalesce(category, '') || '|' || coalesce(brand, '') || '|' || coalesce(to_char(unit_price), '') || '|' || coalesce(to_char(cost), '') || '|' || coalesce(to_char(max_category_discount_pct), '') || '|' || coalesce(to_char(margin_pct), ''))) as record_hash
    from source
)
{% if is_incremental() %}
, current as (
    select *
    from {{ this }}
    where is_current = true
), changes as (
    select
        p.*,
        current.record_hash as existing_hash,
        current.effective_start as existing_start
    from prepared p
    left join current on current.product_id = p.product_id
    where current.record_hash is null or current.record_hash <> p.record_hash
), close_out as (
    select
        current.product_sk,
        current.product_id,
        current.product_name,
        current.category,
        current.brand,
        current.unit_price,
        current.cost,
        current.is_active,
        current.max_category_discount_pct,
        current.unit_margin,
        current.margin_pct,
        current.effective_start,
        changes.ingested_ts as effective_end,
        false as is_current,
        current.record_hash
    from current
    join changes on changes.product_id = current.product_id
    where changes.existing_hash is not null
), new_versions as (
    select
        to_varchar(md5(cast(product_id as varchar) || '-' || to_char(ingested_ts, 'YYYYMMDDHH24MISS'))) as product_sk,
        product_id,
        product_name,
        category,
        brand,
        unit_price,
        cost,
        is_active,
        max_category_discount_pct,
        unit_margin,
        margin_pct,
        ingested_ts as effective_start,
        null as effective_end,
        true as is_current,
        record_hash
    from changes
)
select * from close_out
union all
select * from new_versions
{% else %}
select
    to_varchar(md5(cast(product_id as varchar) || '-' || to_char(ingested_ts, 'YYYYMMDDHH24MISS'))) as product_sk,
    product_id,
    product_name,
    category,
    brand,
    unit_price,
    cost,
    is_active,
    max_category_discount_pct,
    unit_margin,
    margin_pct,
    ingested_ts as effective_start,
    null as effective_end,
    true as is_current,
    record_hash
from prepared
{% endif %}

