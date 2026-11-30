select
    json_extract_scalar(row_json, '$.order_id') as order_id,
    json_extract_scalar(row_json, '$.status') as status,
    seq,
    source_ts
from {{ source('bronze', 'cdc_events') }}
where source_table = 'orders'
  and op in ('c', 'u', 'r')
