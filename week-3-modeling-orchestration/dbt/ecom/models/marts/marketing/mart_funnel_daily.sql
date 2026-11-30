select
    session_date,
    channel,
    count(*) as sessions,
    count_if(product_views > 0) as viewed_product,
    count_if(add_to_carts > 0) as added_to_cart,
    count_if(checkout_starts > 0) as started_checkout,
    count_if(converted) as converted,
    round(cast(count_if(converted) as double) / nullif(count(*), 0), 4) as conversion_rate,
    round(cast(count_if(abandoned_cart) as double) / nullif(count_if(add_to_carts > 0), 0), 4) as cart_abandon_rate,
    sum(revenue_usd) as revenue_usd
from {{ ref('fct_sessions') }}
group by session_date, channel
