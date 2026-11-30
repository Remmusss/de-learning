select
    oi.order_item_id,
    oi.order_id,
    oi.product_id,
    o.customer_id,
    o.status as order_status,
    o.currency,
    o.ordered_at,
    cast(o.ordered_at as date) as order_date,
    oi.quantity,
    oi.unit_price,
    oi.quantity * oi.unit_price as line_amount,
    {{ to_usd('oi.quantity * oi.unit_price', 'fx.units_per_usd') }} as line_amount_usd,
    greatest(oi.updated_at, o.updated_at) as updated_at
from {{ ref('stg_order_items') }} as oi
inner join {{ ref('stg_orders') }} as o
    on oi.order_id = o.order_id
left join {{ ref('int_fx_daily') }} as fx
    on fx.currency = o.currency and fx.rate_date = cast(o.ordered_at as date)
