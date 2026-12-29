-- Gold Dimension: Sales representatives (current state).
-- Historical territory/team changes are tracked in gold.snap_sales_reps_history (SCD Type 2).
-- Grain: 1 row per rep_id.

select
    md5(rep_id) as rep_sk,
    rep_id,
    rep_name,
    email,
    is_email_missing,
    team,
    territory,
    monthly_quota_usd,
    is_active,
    updated_at_utc
from {{ ref('stg_sales_reps') }}
