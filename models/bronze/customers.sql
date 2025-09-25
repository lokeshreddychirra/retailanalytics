{{ config(
    materialized='table',
    alias='customers',
    tags=['bronze']
) }}

select
    cast(customer_id as number) as customer_id,
    initcap(trim(first_name)) as first_name,
    initcap(trim(last_name)) as last_name,
    lower(trim(email)) as email,
    trim(phone) as phone,
    upper(trim(loyalty_tier)) as loyalty_tier,
    to_date(signup_date) as signup_date,
    current_timestamp() as ingested_at,
    'seed.raw_customers' as data_source
from {{ ref('raw_customers') }}
