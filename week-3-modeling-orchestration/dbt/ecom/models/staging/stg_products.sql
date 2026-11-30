select
    p.product_id,
    p.sku,
    p.name as product_name,
    p.category_id,
    c.name as category_name,
    coalesce(parent.name, c.name) as department,
    p.price_usd,
    p.is_active,
    p.created_at,
    p.updated_at
from {{ source('silver', 'products') }} as p
left join {{ source('silver', 'categories') }} as c
    on p.category_id = c.category_id
left join {{ source('silver', 'categories') }} as parent
    on c.parent_id = parent.category_id
where not p._is_deleted
