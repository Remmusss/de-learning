select
    dbt_scd_id as product_sk,
    product_id,
    sku,
    product_name,
    category_name,
    department,
    price_usd as list_price_usd,
    is_active,
    case
        when row_number() over (partition by product_id order by dbt_valid_from) = 1 then {{ beginning_of_time() }}
        else cast(dbt_valid_from as timestamp(6) with time zone)
    end as valid_from,
    coalesce(cast(dbt_valid_to as timestamp(6) with time zone), {{ end_of_time() }}) as valid_to,
    dbt_valid_to is null as is_current
from {{ ref('snap_products') }}
