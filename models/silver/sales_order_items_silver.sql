{{ config(
    materialized='incremental',
    alias='sales_order_items',
    unique_key='order_item_id',
    incremental_strategy='merge',
    tags=['silver']
) }}

with orders as (
    select
        order_id,
        customer_id,
        store_id,
        order_date,
        promotion_id,
        order_status,
        ingested_at
    from {{ ref('bronze_orders') }}
), order_items as (
    select
        order_item_id,
        order_id,
        product_id,
        quantity,
        unit_price,
        ingested_at
    from {{ ref('bronze_order_items') }}
    {% if is_incremental() %}
    where ingested_at > (select coalesce(max(ingested_at), to_timestamp('1900-01-01')) from {{ this }})
    {% endif %}
), promotions as (
    select
        promotion_id,
        discount_pct
    from {{ ref('promotions_silver') }}
)
select
    oi.order_item_id,
    oi.order_id,
    o.order_date,
    o.customer_id,
    o.store_id,
    oi.product_id,
    o.promotion_id,
    o.order_status,
    oi.quantity,
    oi.unit_price,
    oi.quantity * oi.unit_price as gross_item_sales,
    coalesce(p.discount_pct, 0) as applied_discount_pct,
    oi.ingested_at
from order_items oi
join orders o on o.order_id = oi.order_id
left join promotions p on p.promotion_id = o.promotion_id
