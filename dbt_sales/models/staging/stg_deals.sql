-- Silver staging: deduplicated deals with messy currency strings parsed and normalized to USD.

with source as (
    select * from {{ source('bronze', 'deals') }}
),

fx as (
    select
        upper(currency_code) as currency_code,
        cast(to_usd_rate as double) as to_usd_rate
    from {{ ref('fx_rates') }}
),

deduped as (
    select
        deal_id,
        account_id,
        rep_id,
        case lower(trim(coalesce(stage, '')))
            when 'discovery' then 'Discovery'
            when 'qualified' then 'Qualified'
            when 'proposal' then 'Proposal'
            when 'negotiation' then 'Negotiation'
            when 'closed won' then 'Closed Won'
            when 'closed lost' then 'Closed Lost'
            when '' then 'Unknown'
            else trim(stage)
        end as stage,
        amount_raw,
        upper(trim(currency)) as currency,
        try_cast(close_date as date) as close_date,
        try_cast(created_at as timestamptz) as created_at_utc,
        try_cast(updated_at as timestamptz) as updated_at_utc,
        _batch_id,
        _ingested_at
    from source
    qualify row_number() over (
        partition by deal_id
        order by try_cast(updated_at as timestamptz) desc nulls last, _ingested_at desc
    ) = 1
),

parsed as (
    select
        *,
        -- Strip currency symbols ($, €, ₹), codes (USD/INR/EUR), commas, and whitespace
        try_cast(
            nullif(
                regexp_replace(trim(coalesce(amount_raw, '')), '[^0-9.\-]', '', 'g'),
                ''
            ) as double
        ) as amount_numeric
    from deduped
)

select
    p.deal_id,
    p.account_id,
    p.rep_id,
    p.stage,
    p.currency,
    p.amount_raw,
    p.amount_numeric as amount_local_raw,
    case
        when p.amount_raw is null then 'missing'
        when p.amount_numeric is null then 'unparseable'
        when p.amount_numeric < 0 then 'negative'
        else 'valid'
    end as amount_quality_status,
    -- Exclude invalid/negative amounts from financial metric column while preserving raw value
    case
        when p.amount_numeric is not null and p.amount_numeric >= 0
            then round(p.amount_numeric * coalesce(fx.to_usd_rate, 1.0), 2)
        else null
    end as amount_usd,
    p.close_date,
    p.created_at_utc,
    p.updated_at_utc,
    p._batch_id,
    p._ingested_at
from parsed p
left join fx
    on p.currency = fx.currency_code
