-- Gold Executive Mart: Sales Rep Performance Leaderboard (powers Streamlit dashboard).
-- Grain: 1 row per rep_id.

with reps as (
    select * from {{ ref('dim_sales_reps') }}
),

deals_agg as (
    select
        rep_id,
        count(*) as total_deals,
        count(*) filter (where stage = 'Closed Won') as won_deals,
        count(*) filter (where stage = 'Closed Lost') as lost_deals,
        count(*) filter (where not is_closed) as open_deals,
        round(coalesce(sum(amount_usd) filter (where stage = 'Closed Won'), 0), 2) as won_revenue_usd,
        round(coalesce(sum(amount_usd) filter (where not is_closed), 0), 2) as open_pipeline_usd,
        round(coalesce(avg(amount_usd) filter (where stage = 'Closed Won'), 0), 2) as avg_won_deal_usd
    from {{ ref('fct_deals') }}
    group by 1
),

calls_agg as (
    select
        rep_id,
        count(*) as total_calls,
        count(*) filter (where outcome in ('Connected', 'Follow-Up Scheduled')) as connected_calls,
        round(coalesce(avg(duration_min), 0), 2) as avg_call_duration_min
    from {{ ref('fct_calls') }}
    where not is_orphan_deal
    group by 1
)

select
    r.rep_sk,
    r.rep_id,
    r.rep_name,
    r.team,
    r.territory,
    r.is_active,
    r.monthly_quota_usd,
    round(r.monthly_quota_usd * 6.0, 2) as six_month_quota_usd,
    coalesce(d.total_deals, 0) as total_deals,
    coalesce(d.won_deals, 0) as won_deals,
    coalesce(d.lost_deals, 0) as lost_deals,
    coalesce(d.open_deals, 0) as open_deals,
    case
        when coalesce(d.won_deals, 0) + coalesce(d.lost_deals, 0) > 0
            then round(100.0 * d.won_deals / (d.won_deals + d.lost_deals), 1)
        else 0.0
    end as win_rate_pct,
    coalesce(d.won_revenue_usd, 0.0) as won_revenue_usd,
    coalesce(d.open_pipeline_usd, 0.0) as open_pipeline_usd,
    coalesce(d.avg_won_deal_usd, 0.0) as avg_won_deal_usd,
    case
        when r.monthly_quota_usd > 0
            then round(100.0 * coalesce(d.won_revenue_usd, 0.0) / (r.monthly_quota_usd * 6.0), 1)
        else 0.0
    end as quota_attainment_pct,
    coalesce(c.total_calls, 0) as total_calls,
    coalesce(c.connected_calls, 0) as connected_calls,
    coalesce(c.avg_call_duration_min, 0.0) as avg_call_duration_min
from reps r
left join deals_agg d
    on r.rep_id = d.rep_id
left join calls_agg c
    on r.rep_id = c.rep_id
order by won_revenue_usd desc
