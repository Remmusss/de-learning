{{
    config(
        materialized='table',
        dist='customer_sk',
        sort=['date_key', 'product_sk'],
        sort_type='compound'
    )
}}

select
    order_item_id,
    order_id,
    customer_sk,
    product_sk,
    date_key,
    ordered_at,
    order_status,
    quantity,
    line_amount_usd,
    is_revenue
from {{ source('lake_marts', 'fct_order_items') }}
