{{ config(
    materialized='incremental',
    alias='sales',
    unique_key='order_item_id',
    incremental_strategy='merge',
    tags=['gold']
) }}

with base as (
    select
        order_item_id,
        order_id,
        order_date,
        customer_id,
        store_id,
        product_id,
        promotion_id,
        order_status,
        quantity,
        unit_price,
        gross_item_sales,
        applied_discount_pct,
        ingested_at
    from {{ ref('sales_order_items_silver') }}
    {% if is_incremental() %}
    where ingested_at > (select coalesce(max(ingested_at), to_timestamp('1900-01-01')) from {{ this }})
    {% endif %}
), completed as (
    select * from base where order_status = 'completed'
), dimmed as (
    select
        c.order_item_id,
        c.order_id,
        c.order_date,
        c.customer_id,
        dc.customer_sk,
        c.store_id,
        ds.store_sk,
        c.product_id,
        dp.product_sk,
        c.promotion_id,
        c.quantity,
        c.unit_price,
        c.gross_item_sales,
        c.gross_item_sales * c.applied_discount_pct as discount_amount,
        c.gross_item_sales - (c.gross_item_sales * c.applied_discount_pct) as net_item_sales,
        c.quantity * dp.cost as total_cost,
        (c.gross_item_sales - (c.gross_item_sales * c.applied_discount_pct)) - (c.quantity * dp.cost) as gross_margin,
        c.ingested_at
    from completed c
    left join {{ ref('dim_customers') }} dc
        on dc.customer_id = c.customer_id
        and to_timestamp(c.order_date) >= dc.effective_start
        and to_timestamp(c.order_date) < coalesce(dc.effective_end, to_timestamp('9999-12-31'))
    left join {{ ref('dim_products') }} dp
        on dp.product_id = c.product_id
        and to_timestamp(c.order_date) >= dp.effective_start
        and to_timestamp(c.order_date) < coalesce(dp.effective_end, to_timestamp('9999-12-31'))
    left join {{ ref('dim_stores') }} ds
        on ds.store_id = c.store_id
)
select * from dimmed


