{{
    config(
        materialized='incremental',
        unique_key='order_item_id',
        incremental_strategy='merge',
        properties=table_properties("'month(ordered_at)'")
    )
}}

with items as (
    select *
    from {{ ref('int_order_items_enriched') }}
    {% if is_incremental() %}
    where updated_at > (select coalesce(max(updated_at), {{ beginning_of_time() }}) from {{ this }})
    {% endif %}
)

select
    items.order_item_id,
    items.order_id,
    c.customer_sk,
    p.product_sk,
    d.date_key,
    items.ordered_at,
    items.order_status,
    items.currency,
    items.quantity,
    items.unit_price,
    items.line_amount,
    items.line_amount_usd,
    items.order_status <> 'cancelled' as is_revenue,
    items.updated_at
from items
left join {{ ref('dim_customer') }} as c
    on items.customer_id = c.customer_id
    and items.ordered_at >= c.valid_from
    and items.ordered_at < c.valid_to
left join {{ ref('dim_product') }} as p
    on items.product_id = p.product_id
    and items.ordered_at >= p.valid_from
    and items.ordered_at < p.valid_to
left join {{ ref('dim_date') }} as d
    on items.order_date = d.date_day
