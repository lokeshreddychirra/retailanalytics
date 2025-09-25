{{ config(
    materialized='incremental',
    alias='fact_store_daily_metrics',
    unique_key=['order_date','store_id'],
    incremental_strategy='merge',
    tags=['gold']
) }}

with base as (
    select
        order_date,
        store_id,
        store_sk,
        net_item_sales,
        discount_amount,
        gross_margin,
        quantity,
        order_id,
        ingested_at
    from {{ ref('sales') }}
    {% if is_incremental() %}
    where order_date >= (select coalesce(max(order_date), to_date('1900-01-01')) from {{ this }})
    {% endif %}
), aggregated as (
    select
        order_date,
        store_id,
        store_sk,
        sum(net_item_sales) as net_sales_amount,
        sum(discount_amount) as discount_amount,
        sum(gross_margin) as gross_margin_amount,
        sum(quantity) as units_sold,
        count(distinct order_id) as order_count
    from base
    group by 1,2,3
)
select
    a.order_date,
    a.store_id,
    ds.store_name,
    ds.region as store_region,
    a.net_sales_amount,
    a.discount_amount,
    a.gross_margin_amount,
    a.units_sold,
    a.order_count,
    current_timestamp() as refreshed_at
from aggregated a
left join {{ ref('dim_stores') }} ds on ds.store_id = a.store_id
