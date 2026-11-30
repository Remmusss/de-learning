with milestones as (
    select
        order_id,
        min(case when status = 'pending' then source_ts end) as ordered_at,
        min(case when status = 'paid' then source_ts end) as paid_at,
        min(case when status = 'shipped' then source_ts end) as shipped_at,
        min(case when status = 'delivered' then source_ts end) as delivered_at,
        min(case when status = 'cancelled' then source_ts end) as cancelled_at,
        max_by(status, seq) as current_status
    from {{ ref('stg_order_status_changes') }}
    group by order_id
)

select
    order_id,
    current_status,
    ordered_at,
    paid_at,
    shipped_at,
    delivered_at,
    cancelled_at,
    date_diff('second', ordered_at, paid_at) as seconds_to_pay,
    date_diff('second', paid_at, shipped_at) as seconds_to_ship,
    date_diff('second', shipped_at, delivered_at) as seconds_to_deliver,
    cancelled_at is not null and paid_at is not null as refunded
from milestones
