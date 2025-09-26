{{ config(
    materialized='incremental',
    alias='inventory_snapshot',
    unique_key=['store_id','product_id','snapshot_date'],
    incremental_strategy='merge',
    tags=['gold']
) }}

{% set inventory_database = var('inventory_snapshots_database', target.database) %}
{% set schema_candidates = [var('inventory_snapshots_schema', 'silver')] %}
{% if target.schema not in schema_candidates %}
    {% do schema_candidates.append(target.schema) %}
{% endif %}
{% set inventory_relation = namespace(rel=None) %}
{% for schema_name in schema_candidates %}
    {% if inventory_relation.rel is none %}
        {% set inventory_relation.rel = adapter.get_relation(database=inventory_database, schema=schema_name, identifier='inventory_snapshots') %}
    {% endif %}
{% endfor %}

{% if inventory_relation.rel is none %}
select
    cast(null as number) as store_id,
    cast(null as varchar) as store_sk,
    cast(null as number) as product_id,
    cast(null as varchar) as product_sk,
    cast(null as date) as snapshot_date,
    cast(null as number) as on_hand_qty,
    cast(null as number) as on_order_qty,
    cast(null as number) as unit_price,
    cast(null as number) as cost,
    cast(null as number) as inventory_retail_value,
    cast(null as number) as inventory_cost_value,
    cast(null as varchar) as inventory_status,
    cast(null as timestamp_ntz) as ingested_at
from (select 1) as empty_source
where 1 = 0
{% else %}
with base as (
    select
        store_id,
        product_id,
        snapshot_date,
        on_hand_qty,
        on_order_qty,
        ingested_at
    from {{ ref('inventory_snapshots_silver') }}
    {% if is_incremental() %}
    where ingested_at > (select coalesce(max(ingested_at), to_timestamp('1900-01-01')) from {{ this }})
    {% endif %}
), dimmed as (
    select
        b.store_id,
        ds.store_sk,
        b.product_id,
        dp.product_sk,
        b.snapshot_date,
        b.on_hand_qty,
        b.on_order_qty,
        dp.unit_price,
        dp.cost,
        b.on_hand_qty * dp.unit_price as inventory_retail_value,
        b.on_hand_qty * dp.cost as inventory_cost_value,
        case
            when b.on_hand_qty + b.on_order_qty < 50 then 'critical'
            when b.on_hand_qty < 100 then 'monitor'
            else 'healthy'
        end as inventory_status,
        b.ingested_at
    from base b
    left join {{ ref('dim_products') }} dp
        on dp.product_id = b.product_id
        and to_timestamp(b.snapshot_date) >= dp.effective_start
        and to_timestamp(b.snapshot_date) < coalesce(dp.effective_end, to_timestamp('9999-12-31'))
    left join {{ ref('dim_stores') }} ds
        on ds.store_id = b.store_id
)
select * from dimmed
{% endif %}

