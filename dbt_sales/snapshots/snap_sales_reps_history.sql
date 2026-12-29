{% snapshot snap_sales_reps_history %}

{{
    config(
        target_schema='gold',
        unique_key='rep_id',
        strategy='check',
        check_cols=['team', 'territory', 'monthly_quota_usd', 'is_active'],
        invalidate_hard_deletes=True
    )
}}

select
    rep_id,
    rep_name,
    email,
    team,
    territory,
    monthly_quota_usd,
    is_active,
    updated_at_utc
from {{ ref('stg_sales_reps') }}

{% endsnapshot %}
