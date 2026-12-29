{% snapshot snap_deals_history %}

{{
    config(
        target_schema='gold',
        unique_key='deal_id',
        strategy='check',
        check_cols=['stage', 'amount_usd', 'rep_id', 'close_date'],
        invalidate_hard_deletes=True
    )
}}

select
    deal_id,
    account_id,
    rep_id,
    stage,
    amount_usd,
    currency,
    close_date,
    updated_at_utc
from {{ ref('stg_deals') }}

{% endsnapshot %}
