{{ config(
    materialized='incremental',
    alias='customers',
    unique_key='customer_id',
    incremental_strategy='merge',
    tags=['silver']
) }}

with source as (
    select
        customer_id,
        first_name,
        last_name,
        email,
        phone,
        loyalty_tier,
        signup_date,
        ingested_at
    from {{ ref('bronze_customers') }}
    {% if is_incremental() %}
    where ingested_at > (select coalesce(max(ingested_at), to_timestamp('1900-01-01')) from {{ this }})
    {% endif %}
), ranked as (
    select
        *,
        row_number() over (partition by customer_id order by ingested_at desc) as row_num
    from source
)
select
    customer_id,
    first_name,
    last_name,
    email,
    phone,
    loyalty_tier,
    signup_date,
    concat(first_name, ' ', last_name) as full_name,
    ingested_at
from ranked
where row_num = 1
