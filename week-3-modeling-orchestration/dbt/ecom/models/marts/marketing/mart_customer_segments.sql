with orders as (
    select customer_id, order_id, ordered_at, total_amount_usd
    from {{ ref('fct_orders') }}
    where is_revenue
),

rfm as (
    select
        customer_id,
        date_diff('day', max(ordered_at), current_timestamp) as recency_days,
        count(*) as frequency,
        cast(sum(total_amount_usd) as decimal(14, 2)) as monetary_usd
    from orders
    group by customer_id
),

scored as (
    select
        *,
        ntile(5) over (order by recency_days desc) as r_score,
        ntile(5) over (order by frequency) as f_score,
        ntile(5) over (order by monetary_usd) as m_score
    from rfm
),

segmented as (
    select
        *,
        case
            when r_score >= 4 and f_score >= 4 and m_score >= 4 then 'champions'
            when r_score >= 3 and f_score >= 3 then 'loyal'
            when r_score >= 4 and f_score <= 2 then 'new'
            when r_score <= 2 and f_score >= 3 then 'at_risk'
            else 'hibernating'
        end as segment
    from scored
),

favourite_department as (
    select customer_id, max_by(department, spend) as department
    from (
        select i.customer_id, p.department, sum(i.line_amount_usd) as spend
        from {{ ref('int_order_items_enriched') }} as i
        inner join {{ ref('stg_products') }} as p on i.product_id = p.product_id
        group by i.customer_id, p.department
    ) as dept_spend
    group by customer_id
),

popular as (
    select
        p.department,
        i.product_id,
        sum(i.line_amount_usd) as revenue_usd,
        row_number() over (partition by p.department order by sum(i.line_amount_usd) desc) as rank_in_department
    from {{ ref('int_order_items_enriched') }} as i
    inner join {{ ref('stg_products') }} as p on i.product_id = p.product_id
    where i.ordered_at >= current_timestamp - interval '30' day and p.is_active
    group by p.department, i.product_id
),

purchased as (
    select distinct customer_id, product_id
    from {{ ref('int_order_items_enriched') }}
),

recommendations as (
    select
        f.customer_id,
        slice(array_agg(pop.product_id order by pop.rank_in_department), 1, 5) as recommended_product_ids
    from favourite_department as f
    inner join popular as pop
        on f.department = pop.department and pop.rank_in_department <= 20
    left join purchased as b
        on b.customer_id = f.customer_id and b.product_id = pop.product_id
    where b.product_id is null
    group by f.customer_id
)

select
    s.customer_id,
    s.segment,
    s.recency_days,
    s.frequency,
    s.monetary_usd,
    s.r_score,
    s.f_score,
    s.m_score,
    coalesce(r.recommended_product_ids, cast(array[] as array(varchar))) as recommended_product_ids
from segmented as s
left join recommendations as r
    on s.customer_id = r.customer_id
