-- Silver staging: deduplicated invoices with USD normalization and credit memo flagging.

with source as (
    select * from {{ source('bronze', 'invoices') }}
),

fx as (
    select
        upper(currency_code) as currency_code,
        cast(to_usd_rate as double) as to_usd_rate
    from {{ ref('fx_rates') }}
),

deduped as (
    select
        invoice_id,
        deal_id,
        cast(billed_amount as double) as billed_amount_local,
        upper(trim(currency)) as currency,
        trim(status) as status,
        try_cast(billed_date as date) as billed_date,
        try_cast(paid_date as date) as paid_date,
        try_cast(updated_at as timestamptz) as updated_at_utc,
        _batch_id,
        _ingested_at
    from source
    qualify row_number() over (
        partition by invoice_id
        order by try_cast(updated_at as timestamptz) desc nulls last, _ingested_at desc
    ) = 1
)

select
    d.invoice_id,
    d.deal_id,
    d.billed_amount_local,
    round(d.billed_amount_local * coalesce(fx.to_usd_rate, 1.0), 2) as billed_amount_usd,
    (d.billed_amount_local < 0) as is_credit_memo,
    d.currency,
    d.status,
    d.billed_date,
    d.paid_date,
    d.updated_at_utc,
    d._batch_id,
    d._ingested_at
from deduped d
left join fx
    on d.currency = fx.currency_code
