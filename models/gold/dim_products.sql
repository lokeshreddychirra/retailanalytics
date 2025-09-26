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
    from {{ ref('promotions_silver') }}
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
    from {{ ref('products_silver') }} p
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
, current_snapshot as (
    select *
    from {{ this }}
    where is_current = true
), changes as (
    select
        p.*,
        current_snapshot.record_hash as existing_hash,
        current_snapshot.effective_start as existing_start
    from prepared p
    left join current_snapshot on current_snapshot.product_id = p.product_id
    where current_snapshot.record_hash is null or current_snapshot.record_hash <> p.record_hash
), close_out as (
    select
        current_snapshot.product_sk,
        current_snapshot.product_id,
        current_snapshot.product_name,
        current_snapshot.category,
        current_snapshot.brand,
        current_snapshot.unit_price,
        current_snapshot.cost,
        current_snapshot.is_active,
        current_snapshot.max_category_discount_pct,
        current_snapshot.unit_margin,
        current_snapshot.margin_pct,
        current_snapshot.effective_start,
        changes.ingested_ts as effective_end,
        false as is_current,
        current_snapshot.record_hash
    from current_snapshot
    join changes on changes.product_id = current_snapshot.product_id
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


