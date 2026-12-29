-- Singular reconciliation test: guarantees NO fan-out double counting
-- when joining deals to aggregated calls & invoices in gold.fct_deals.

with silver_total as (
    select round(coalesce(sum(amount_usd), 0), 2) as total_usd
    from {{ ref('stg_deals') }}
),

gold_total as (
    select round(coalesce(sum(amount_usd), 0), 2) as total_usd
    from {{ ref('fct_deals') }}
)

select
    s.total_usd as silver_total_usd,
    g.total_usd as gold_total_usd,
    abs(s.total_usd - g.total_usd) as diff_usd
from silver_total s
cross join gold_total g
where abs(s.total_usd - g.total_usd) > 0.01
