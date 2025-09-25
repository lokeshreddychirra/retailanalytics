{{ config(
    materialized='table',
    alias='stores',
    tags=['bronze']
) }}

select
    cast(store_id as number) as store_id,
    trim(store_name) as store_name,
    initcap(trim(region)) as region,
    initcap(trim(city)) as city,
    upper(trim(state)) as state,
    to_date(opened_date) as opened_date,
    current_timestamp() as ingested_at,
    'seed.raw_stores' as data_source
from {{ ref('raw_stores') }}
