select
    rate_date,
    currency,
    rate as units_per_usd
from {{ source('bronze', 'fx_rates') }}
where base_currency = 'USD'
