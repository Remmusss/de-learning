select
    order_item_id,
    order_id,
    product_id,
    quantity,
    unit_price,
    created_at,
    updated_at
from {{ source('silver', 'order_items') }}
where not _is_deleted
