select
    {{ dbt_utils.generate_surrogate_key(['v.customer_id', 'v.valid_from']) }} as customer_sk,
    v.customer_id,
    to_hex(sha256(to_utf8(c.email))) as email_sha256,
    v.country_code,
    coalesce(geo.country_name, v.country_code) as country_name,
    coalesce(geo.region, 'Unknown') as region,
    v.currency,
    v.loyalty_tier,
    v.marketing_opt_in,
    c.created_at as signed_up_at,
    v.valid_from,
    v.valid_to,
    v.is_current
from {{ ref('int_customer_versions') }} as v
left join {{ ref('stg_customers') }} as c
    on v.customer_id = c.customer_id
left join {{ ref('countries') }} as geo
    on v.country_code = geo.country_code
