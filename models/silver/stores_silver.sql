{{ config(
    materialized='incremental',
    alias='stores',
    unique_key='store_id',
    incremental_strategy='merge',
    tags=['silver']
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
    from {{ ref('bronze_stores') }}
    {% if is_incremental() %}
    where ingested_at > (select coalesce(max(ingested_at), to_timestamp('1900-01-01')) from {{ this }})
    {% endif %}
), ranked as (
    select
        *,
        row_number() over (partition by store_id order by ingested_at desc) as row_num
    from source
)
select
    store_id,
    store_name,
    region,
    city,
    state,
    opened_date,
    ingested_at
from ranked
where row_num = 1
