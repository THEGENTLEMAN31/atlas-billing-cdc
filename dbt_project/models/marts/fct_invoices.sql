with invoices as (
    select * from {{ ref('stg_invoices') }}
),
subscriptions as (
    select subscription_id, customer_id, plan_id
    from {{ ref('dim_subscription_current') }}
)
select
    i.invoice_id,
    i.subscription_id,
    s.customer_id,
    s.plan_id,
    i.period_start,
    i.period_end,
    i.amount_cents,
    i.status,
    i.issued_at
from invoices i
left join subscriptions s
    on i.subscription_id = s.subscription_id
