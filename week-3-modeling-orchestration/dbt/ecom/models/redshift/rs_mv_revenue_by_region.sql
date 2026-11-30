{{ config(materialized='materialized_view', auto_refresh=false) }}

select
    d.date_key,
    c.region,
    count(distinct f.order_id) as orders,
    sum(f.line_amount_usd) as revenue_usd
from {{ ref('rs_fct_order_items') }} as f
inner join {{ ref('rs_dim_customer') }} as c
    on f.customer_sk = c.customer_sk
inner join {{ source('lake_marts', 'dim_date') }} as d
    on f.date_key = d.date_key
where f.is_revenue
group by d.date_key, c.region
