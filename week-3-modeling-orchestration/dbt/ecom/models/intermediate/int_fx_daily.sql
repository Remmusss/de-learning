with bounds as (
    select least(min(rate_date), date '2024-01-01') as start_date
    from {{ ref('stg_fx_rates') }}
),

days as (
    select day as rate_date
    from bounds
    cross join unnest(sequence(start_date, current_date, interval '1' day)) as t (day)
),

grid as (
    select days.rate_date, currencies.currency
    from days
    cross join (select distinct currency from {{ ref('stg_fx_rates') }}) as currencies
),

filled as (
    select
        grid.rate_date,
        grid.currency,
        last_value(fx.units_per_usd) ignore nulls over (
            partition by grid.currency order by grid.rate_date
            rows between unbounded preceding and current row
        ) as forward_filled,
        first_value(fx.units_per_usd) ignore nulls over (
            partition by grid.currency order by grid.rate_date
            rows between unbounded preceding and unbounded following
        ) as earliest_known
    from grid
    left join {{ ref('stg_fx_rates') }} as fx
        on grid.rate_date = fx.rate_date and grid.currency = fx.currency
)

select
    rate_date,
    currency,
    coalesce(forward_filled, earliest_known) as units_per_usd
from filled
