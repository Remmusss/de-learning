select
    payment_id,
    order_id,
    method,
    status,
    amount,
    currency,
    created_at,
    updated_at
from {{ source('silver', 'payments') }}
where not _is_deleted
