with payments as (
    select * from {{ ref('stg_payments') }}
),
invoices as (
    select invoice_id, subscription_id, customer_id
    from {{ ref('fct_invoices') }}
)
select
    p.payment_id,
    p.invoice_id,
    i.subscription_id,
    i.customer_id,
    p.amount_cents,
    p.status,
    p.attempt_number,
    p.event_ts
from payments p
left join invoices i
    on p.invoice_id = i.invoice_id
