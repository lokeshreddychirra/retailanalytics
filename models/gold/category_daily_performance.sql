{% set category_fallback_raw = var('category_fallback_label', 'Unknown') %}
{% set category_fallback_sql = "'" ~ (category_fallback_raw | replace("'", "''")) ~ "'" %}

{{ config(
    materialized='incremental',
    alias='category_daily_performance',
    unique_key=['order_date','product_category'],
    incremental_strategy='merge',
    tags=['gold'],
    post_hook=[
        "update {{ this }} set product_category = " ~ category_fallback_sql ~ " where product_category is null"
    ]
) }}

with base as (
    select
        order_date,
        product_id,
        net_item_sales,
        discount_amount,
        total_cost,
        gross_margin,
        quantity,
        order_id,
        ingested_at
    from {{ ref('sales') }}
    {% if is_incremental() %}
    where order_date >= (select coalesce(max(order_date), to_date('1900-01-01')) from {{ this }})
    {% endif %}
), enriched as (
    select
        b.order_date,
        coalesce(dp.category, {{ category_fallback_sql }}) as product_category,
        b.net_item_sales,
        b.discount_amount,
        b.total_cost,
        b.gross_margin,
        b.quantity,
        b.order_id
    from base b
    left join {{ ref('dim_products') }} dp
        on dp.product_id = b.product_id
        and to_timestamp(b.order_date) >= dp.effective_start
        and to_timestamp(b.order_date) < coalesce(dp.effective_end, to_timestamp('9999-12-31'))
), aggregated as (
    select
        order_date,
        product_category,
        sum(net_item_sales) as net_sales_amount,
        sum(discount_amount) as discount_amount,
        sum(total_cost) as total_cost_amount,
        sum(gross_margin) as gross_margin_amount,
        case when sum(net_item_sales) = 0 then null else sum(gross_margin) / sum(net_item_sales) end as realized_margin_pct,
        count(distinct order_id) as order_count,
        sum(quantity) as units_sold
    from enriched
    group by 1,2
)
select * from aggregated
