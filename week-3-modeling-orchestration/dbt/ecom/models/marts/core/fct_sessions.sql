{{
    config(
        materialized='incremental',
        unique_key='session_id',
        incremental_strategy='merge',
        properties=table_properties("'day(session_start)'")
    )
}}

with events as (
    select *
    from {{ ref('stg_clickstream') }}
    {% if is_incremental() %}
    where session_id in (
        select session_id
        from {{ ref('stg_clickstream') }}
        where received_ts > (
            select coalesce(max(last_received_ts), {{ beginning_of_time() }})
                - interval '{{ var("session_lookback_hours") }}' hour
            from {{ this }}
        )
    )
    {% endif %}
)

select
    session_id,
    max(customer_id) as customer_id,
    min(event_ts) as session_start,
    max(event_ts) as session_end,
    cast(min(event_ts) as date) as session_date,
    date_diff('second', min(event_ts), max(event_ts)) as duration_seconds,
    min_by(channel, event_ts) as channel,
    count(*) as events,
    count_if(event_type = 'product_view') as product_views,
    count_if(event_type = 'search') as searches,
    count_if(event_type = 'add_to_cart') as add_to_carts,
    count_if(event_type = 'checkout_start') as checkout_starts,
    count_if(event_type = 'purchase') as purchases,
    count_if(event_type = 'purchase') > 0 as converted,
    count_if(event_type = 'add_to_cart') > 0 and count_if(event_type = 'purchase') = 0 as abandoned_cart,
    coalesce(sum(case when event_type = 'purchase' then price_usd end), 0) as revenue_usd,
    count_if(is_late) as late_events,
    max(received_ts) as last_received_ts
from events
group by session_id
