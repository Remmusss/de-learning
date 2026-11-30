select
    json_extract_scalar(row_json, '$.customer_id') as customer_id,
    json_extract_scalar(row_json, '$.country_code') as country_code,
    json_extract_scalar(row_json, '$.currency') as currency,
    json_extract_scalar(row_json, '$.loyalty_tier') as loyalty_tier,
    cast(json_extract_scalar(row_json, '$.marketing_opt_in') as boolean) as marketing_opt_in,
    op,
    seq,
    source_ts
from {{ source('bronze', 'cdc_events') }}
where source_table = 'customers'
