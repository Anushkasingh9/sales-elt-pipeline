-- Singular business rule test: gold.fct_deals must never expose negative deal amounts.

select
    deal_id,
    amount_usd
from {{ ref('fct_deals') }}
where amount_usd < 0
