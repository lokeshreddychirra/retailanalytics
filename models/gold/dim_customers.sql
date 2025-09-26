{{ config(
    materialized='incremental',
    alias='dim_customers',
    unique_key=['customer_id','effective_start'],
    incremental_strategy='merge',
    tags=['gold']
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
        ingested_at,
        concat(first_name, ' ', last_name) as full_name,
        case
            when loyalty_tier = 'GOLD' then 'High Value'
            when loyalty_tier = 'SILVER' then 'Growth'
            else 'Emerging'
        end as customer_segment
    from {{ ref('customers_silver') }}
), prepared as (
    select
        customer_id,
        first_name,
        last_name,
        full_name,
        email,
        phone,
        loyalty_tier,
        customer_segment,
        signup_date,
        date_trunc('second', ingested_at) as ingested_ts,
        to_varchar(md5(coalesce(first_name, '') || '|' || coalesce(last_name, '') || '|' || coalesce(email, '') || '|' || coalesce(loyalty_tier, ''))) as record_hash
    from source
)
{% if is_incremental() %}
, current_snapshot as (
    select *
    from {{ this }}
    where is_current = true
), changes as (
    select
        p.*,
        current_snapshot.record_hash as existing_hash,
        current_snapshot.effective_start as existing_start
    from prepared p
    left join current_snapshot on current_snapshot.customer_id = p.customer_id
    where current_snapshot.record_hash is null or current_snapshot.record_hash <> p.record_hash
), close_out as (
    select
        current_snapshot.customer_sk,
        current_snapshot.customer_id,
        current_snapshot.first_name,
        current_snapshot.last_name,
        current_snapshot.full_name,
        current_snapshot.email,
        current_snapshot.phone,
        current_snapshot.loyalty_tier,
        current_snapshot.customer_segment,
        current_snapshot.signup_date,
        current_snapshot.effective_start,
        changes.ingested_ts as effective_end,
        false as is_current,
        current_snapshot.record_hash
    from current_snapshot
    join changes on changes.customer_id = current_snapshot.customer_id
    where changes.existing_hash is not null
), new_versions as (
    select
        to_varchar(md5(cast(customer_id as varchar) || '-' || to_char(ingested_ts, 'YYYYMMDDHH24MISS'))) as customer_sk,
        customer_id,
        first_name,
        last_name,
        full_name,
        email,
        phone,
        loyalty_tier,
        customer_segment,
        signup_date,
        ingested_ts as effective_start,
        null as effective_end,
        true as is_current,
        record_hash
    from changes
)
select * from close_out
union all
select * from new_versions
{% else %}
select
    to_varchar(md5(cast(customer_id as varchar) || '-' || to_char(ingested_ts, 'YYYYMMDDHH24MISS'))) as customer_sk,
    customer_id,
    first_name,
    last_name,
    full_name,
    email,
    phone,
    loyalty_tier,
    customer_segment,
    signup_date,
    ingested_ts as effective_start,
    null as effective_end,
    true as is_current,
    record_hash
from prepared
{% endif %}


