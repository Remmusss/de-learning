with changes as (
    select
        customer_id,
        country_code,
        currency,
        loyalty_tier,
        marketing_opt_in,
        seq,
        source_ts,
        to_hex(md5(to_utf8(concat_ws(
            '|', country_code, currency, loyalty_tier, cast(marketing_opt_in as varchar)
        )))) as attributes_hash
    from {{ ref('stg_customer_changes') }}
    where op <> 'd'
),

flagged as (
    select
        *,
        lag(attributes_hash) over (partition by customer_id order by seq) as previous_hash
    from changes
),

versions as (
    select *
    from flagged
    where previous_hash is null or previous_hash <> attributes_hash
)

select
    customer_id,
    country_code,
    currency,
    loyalty_tier,
    marketing_opt_in,
    case
        when row_number() over (partition by customer_id order by seq) = 1 then {{ beginning_of_time() }}
        else source_ts
    end as valid_from,
    coalesce(lead(source_ts) over (partition by customer_id order by seq), {{ end_of_time() }}) as valid_to,
    lead(source_ts) over (partition by customer_id order by seq) is null as is_current
from versions
