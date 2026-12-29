-- Gold Fact: Sales call events with explicit orphan FK flagging.
-- Grain: 1 row per call_id.

with calls as (
    select * from {{ ref('stg_calls') }}
),

valid_deals as (
    select distinct deal_id from {{ ref('stg_deals') }}
)

select
    md5(c.call_id) as call_sk,
    c.call_id,
    c.deal_id,
    md5(c.rep_id) as rep_sk,
    c.rep_id,
    case
        when c.called_at_utc is not null then cast(strftime(cast(c.called_at_utc as date), '%Y%m%d') as integer)
        else null
    end as call_date_key,
    c.duration_sec,
    c.duration_min,
    c.outcome,
    c.called_at_utc,
    c.is_timestamp_invalid,
    (d.deal_id is null) as is_orphan_deal,
    c.notes
from calls c
left join valid_deals d
    on c.deal_id = d.deal_id
