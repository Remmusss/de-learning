with days as (
    select day as date_day
    from unnest(sequence(date '2024-01-01', current_date + interval '365' day, interval '1' day)) as t (day)
)

select
    cast(date_format(date_day, '%Y%m%d') as integer) as date_key,
    date_day,
    year(date_day) as year,
    quarter(date_day) as quarter,
    month(date_day) as month,
    date_format(date_day, '%M') as month_name,
    week(date_day) as iso_week,
    day_of_week(date_day) as iso_day_of_week,
    date_format(date_day, '%W') as day_name,
    day_of_week(date_day) in (6, 7) as is_weekend,
    date_trunc('month', date_day) as month_start
from days
