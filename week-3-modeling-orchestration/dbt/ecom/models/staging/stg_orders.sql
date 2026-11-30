select
    order_id,
    customer_id,
    cart_id,
    status,
    currency,
    subtotal,
    shipping_fee,
    total_amount,
    shipping_address_id,
    created_at as ordered_at,
    updated_at
from {{ source('silver', 'orders') }}
where not _is_deleted
