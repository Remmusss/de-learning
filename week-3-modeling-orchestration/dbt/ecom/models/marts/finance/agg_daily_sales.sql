select
    d.date_day,
    cast(count(*) as bigint) as orders,
    cast(sum(o.total_amount_usd) as decimal(18, 2)) as revenue_usd,
    cast(avg(o.total_amount_usd) as decimal(18, 2)) as avg_order_value_usd,
    cast(sum(o.units) as bigint) as units
from {{ ref('fct_orders') }} as o
inner join {{ ref('dim_date') }} as d
    on o.date_key = d.date_key
where o.is_revenue
group by d.date_day
