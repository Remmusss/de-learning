with lines as (
    select
        order_id,
        count(*) as line_count,
        sum(quantity) as units,
        sum(line_amount_usd) as items_amount_usd
    from {{ ref('int_order_items_enriched') }}
    group by order_id
)

select
    o.order_id,
    c.customer_sk,
    o.customer_id,
    d.date_key,
    o.ordered_at,
    o.status,
    o.currency,
    o.total_amount,
    {{ to_usd('o.total_amount', 'fx.units_per_usd') }} as total_amount_usd,
    {{ to_usd('o.shipping_fee', 'fx.units_per_usd') }} as shipping_fee_usd,
    lines.line_count,
    lines.units,
    lines.items_amount_usd,
    o.status <> 'cancelled' as is_revenue,
    o.updated_at
from {{ ref('stg_orders') }} as o
inner join lines
    on o.order_id = lines.order_id
left join {{ ref('int_fx_daily') }} as fx
    on fx.currency = o.currency and fx.rate_date = cast(o.ordered_at as date)
left join {{ ref('dim_customer') }} as c
    on o.customer_id = c.customer_id
    and o.ordered_at >= c.valid_from
    and o.ordered_at < c.valid_to
left join {{ ref('dim_date') }} as d
    on cast(o.ordered_at as date) = d.date_day
