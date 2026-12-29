-- Gold Fact: Deals pipeline enriched with call activity & billing aggregates.
-- Grain: 1 row per deal_id (pre-aggregated CTEs prevent fan-out double counting!).

with deals as (
    select * from {{ ref('stg_deals') }}
),

call_agg as (
    select
        deal_id,
        count(*) as call_count,
        count(*) filter (where outcome in ('Connected', 'Follow-Up Scheduled')) as meaningful_call_count,
        round(coalesce(sum(duration_min), 0), 2) as total_call_duration_min
    from {{ ref('stg_calls') }}
    group by 1
),

inv_agg as (
    select
        deal_id,
        count(*) as invoice_count,
        round(coalesce(sum(billed_amount_usd) filter (where status <> 'Void'), 0), 2) as total_billed_usd,
        round(coalesce(sum(billed_amount_usd) filter (where status = 'Paid'), 0), 2) as total_paid_usd
    from {{ ref('stg_invoices') }}
    group by 1
)

select
    md5(d.deal_id) as deal_sk,
    d.deal_id,
    md5(d.account_id) as account_sk,
    d.account_id,
    md5(d.rep_id) as rep_sk,
    d.rep_id,
    cast(strftime(cast(d.created_at_utc as date), '%Y%m%d') as integer) as created_date_key,
    case
        when d.close_date is not null then cast(strftime(d.close_date, '%Y%m%d') as integer)
        else null
    end as close_date_key,
    d.stage,
    (d.stage in ('Closed Won', 'Closed Lost')) as is_closed,
    (d.stage = 'Closed Won') as is_won,
    d.currency,
    d.amount_quality_status,
    d.amount_usd,
    coalesce(c.call_count, 0) as call_count,
    coalesce(c.meaningful_call_count, 0) as meaningful_call_count,
    coalesce(c.total_call_duration_min, 0.0) as total_call_duration_min,
    coalesce(i.invoice_count, 0) as invoice_count,
    coalesce(i.total_billed_usd, 0.0) as total_billed_usd,
    coalesce(i.total_paid_usd, 0.0) as total_paid_usd,
    case
        when d.stage = 'Closed Won' and d.amount_usd is not null
            then round(d.amount_usd - coalesce(i.total_billed_usd, 0.0), 2)
        else null
    end as billing_gap_usd,
    d.close_date,
    d.created_at_utc,
    d.updated_at_utc
from deals d
left join call_agg c
    on d.deal_id = c.deal_id
left join inv_agg i
    on d.deal_id = i.deal_id
