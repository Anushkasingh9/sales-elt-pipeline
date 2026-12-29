-- Silver staging: latest state of each sales rep (territory moves tracked in Day 4 SCD Type 2).

with source as (
    select * from {{ source('bronze', 'sales_reps') }}
),

deduped as (
    select
        rep_id,
        trim(rep_name) as rep_name,
        nullif(lower(trim(email)), '') as email,
        trim(team) as team,
        trim(territory) as territory,
        cast(monthly_quota_usd as double) as monthly_quota_usd,
        cast(is_active as boolean) as is_active,
        try_cast(updated_at as timestamptz) as updated_at_utc,
        _batch_id,
        _ingested_at
    from source
    qualify row_number() over (
        partition by rep_id
        order by try_cast(updated_at as timestamptz) desc nulls last, _ingested_at desc
    ) = 1
)

select
    rep_id,
    rep_name,
    email,
    (email is null) as is_email_missing,
    team,
    territory,
    monthly_quota_usd,
    is_active,
    updated_at_utc,
    _batch_id,
    _ingested_at
from deduped
