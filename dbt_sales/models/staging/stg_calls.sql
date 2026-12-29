-- Silver staging: deduplicated sales calls with mixed timezone formats parsed safely to UTC.

with source as (
    select * from {{ source('bronze', 'calls') }}
),

deduped as (
    select
        call_id,
        deal_id,
        rep_id,
        cast(duration_sec as bigint) as duration_sec,
        trim(outcome) as outcome,
        called_at as called_at_raw,
        -- Handle ISO-8601 (+00:00 / +05:30), naive 'YYYY-MM-DD HH:MM:SS', and 'DD/MM/YYYY HH:MM'
        coalesce(
            try_cast(called_at as timestamptz),
            try_cast(try_strptime(called_at, '%Y-%m-%d %H:%M:%S') as timestamptz),
            try_cast(try_strptime(called_at, '%d/%m/%Y %H:%M') as timestamptz)
        ) as called_at_utc,
        nullif(trim(notes), '') as notes,
        _batch_id,
        _ingested_at
    from source
    qualify row_number() over (
        partition by call_id
        order by _ingested_at desc
    ) = 1
)

select
    call_id,
    deal_id,
    rep_id,
    duration_sec,
    round(duration_sec / 60.0, 2) as duration_min,
    outcome,
    called_at_raw,
    called_at_utc,
    (called_at_utc is null) as is_timestamp_invalid,
    notes,
    _batch_id,
    _ingested_at
from deduped
