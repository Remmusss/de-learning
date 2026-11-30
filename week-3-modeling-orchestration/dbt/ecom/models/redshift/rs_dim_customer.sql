{{ config(materialized='table', dist='all', sort=['customer_id']) }}

select customer_sk, customer_id, country_code, region, loyalty_tier, valid_from, valid_to, is_current
from {{ source('lake_marts', 'dim_customer') }}
