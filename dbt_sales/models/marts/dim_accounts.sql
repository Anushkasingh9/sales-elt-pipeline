-- Gold Dimension: B2B customer accounts with lifetime deal summary.
-- Grain: 1 row per account_id.

with accounts as (
    select * from {{ ref('stg_accounts') }}
),

deal_rollup as (
    select
        account_id,
        min(cast(created_at_utc as date)) as first_deal_date,
        count(*) as total_lifetime_deals,
        count(*) filter (where stage = 'Closed Won') as won_deals_count,
        round(coalesce(sum(amount_usd) filter (where stage = 'Closed Won'), 0), 2) as total_won_revenue_usd
    from {{ ref('stg_deals') }}
    group by 1
)

select
    md5(a.account_id) as account_sk,
    a.account_id,
    a.company_name,
    a.industry,
    a.is_industry_missing,
    a.segment,
    a.country,
    a.region,
    a.default_currency,
    cast(a.created_at_utc as date) as account_created_date,
    d.first_deal_date,
    coalesce(d.total_lifetime_deals, 0) as total_lifetime_deals,
    coalesce(d.won_deals_count, 0) as won_deals_count,
    coalesce(d.total_won_revenue_usd, 0.0) as total_won_revenue_usd,
    a.updated_at_utc
from accounts a
left join deal_rollup d
    on a.account_id = d.account_id
