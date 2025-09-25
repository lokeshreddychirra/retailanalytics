{{ config(
    materialized='incremental',
    alias='dim_stores',
    unique_key='store_id',
    incremental_strategy='merge',
    tags=['gold']
) }}

with source as (
    select
        store_id,
        store_name,
        region,
        city,
        state,
        opened_date,
        ingested_at
    from {{ ref('stores_silver') }}
    {% if is_incremental() %}
    where ingested_at > (select coalesce(max(ingested_at), to_timestamp('1900-01-01')) from {{ this }})
    {% endif %}
)
select
    to_varchar(md5(cast(store_id as varchar))) as store_sk,
    store_id,
    store_name,
    region,
    city,
    state,
    opened_date,
    datediff('year', opened_date, current_date()) as years_open,
    case
        when region in ('East', 'West') then 'Coastal'
        else 'Interior'
    end as operating_zone,
    ingested_at
from source


