-- Silver staging: deduplicated, trimmed, standardized B2B customer accounts.

with source as (
    select * from {{ source('bronze', 'accounts') }}
),

deduped as (
    select
        account_id,
        trim(regexp_replace(company_name, '\s+', ' ', 'g')) as company_name_raw,
        nullif(trim(industry), '') as industry_raw,
        trim(segment) as segment,
        trim(country) as country,
        upper(trim(region)) as region,
        upper(trim(default_currency)) as default_currency,
        try_cast(created_at as timestamptz) as created_at_utc,
        try_cast(updated_at as timestamptz) as updated_at_utc,
        _batch_id,
        _ingested_at
    from source
    qualify row_number() over (
        partition by account_id
        order by try_cast(updated_at as timestamptz) desc nulls last, _ingested_at desc
    ) = 1
)

select
    account_id,
    -- Preserve readable company name (normalize shouty ALL-CAPS imports to Title Case)
    case
        when company_name_raw = upper(company_name_raw) then {{ title_case('company_name_raw') }}
        else company_name_raw
    end as company_name,
    coalesce(industry_raw, 'Unknown') as industry,
    (industry_raw is null) as is_industry_missing,
    segment,
    country,
    region,
    default_currency,
    created_at_utc,
    updated_at_utc,
    _batch_id,
    _ingested_at
from deduped
