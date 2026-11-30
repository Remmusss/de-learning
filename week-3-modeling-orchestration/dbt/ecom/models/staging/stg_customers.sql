select
    customer_id,
    lower(email) as email,
    full_name,
    phone,
    country_code,
    currency,
    loyalty_tier,
    marketing_opt_in,
    created_at,
    updated_at
from {{ source('silver', 'customers') }}
where not _is_deleted
