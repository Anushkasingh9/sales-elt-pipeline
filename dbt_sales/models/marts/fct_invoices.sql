-- Gold Fact: Billing invoices with days-to-pay and orphan FK flagging.
-- Grain: 1 row per invoice_id.

with invoices as (
    select * from {{ ref('stg_invoices') }}
),

valid_deals as (
    select distinct deal_id from {{ ref('stg_deals') }}
)

select
    md5(i.invoice_id) as invoice_sk,
    i.invoice_id,
    i.deal_id,
    case
        when i.billed_date is not null then cast(strftime(i.billed_date, '%Y%m%d') as integer)
        else null
    end as billed_date_key,
    case
        when i.paid_date is not null then cast(strftime(i.paid_date, '%Y%m%d') as integer)
        else null
    end as paid_date_key,
    i.status,
    i.currency,
    i.billed_amount_local,
    i.billed_amount_usd,
    i.is_credit_memo,
    (d.deal_id is null) as is_orphan_deal,
    case
        when i.paid_date is not null and i.billed_date is not null
            then datediff('day', i.billed_date, i.paid_date)
        else null
    end as days_to_pay,
    i.billed_date,
    i.paid_date,
    i.updated_at_utc
from invoices i
left join valid_deals d
    on i.deal_id = d.deal_id
