select
    event_id,
    event_type,
    session_id,
    user_id as customer_id,
    product_id,
    order_id,
    price_usd,
    quantity,
    page,
    referrer,
    case
        when referrer is null then 'direct'
        when referrer like '%google%' then 'organic_search'
        when referrer like '%facebook%' or referrer like '%tiktok%' then 'social'
        when referrer like '%newsletter%' then 'email'
        else 'referral'
    end as channel,
    event_ts,
    received_ts,
    event_date,
    is_late
from {{ source('silver', 'clickstream') }}
