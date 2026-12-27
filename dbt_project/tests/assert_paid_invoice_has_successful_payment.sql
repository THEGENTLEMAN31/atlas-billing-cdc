-- Business rule: every paid invoice must have a matching succeeded payment.
select i.invoice_id, i.amount_cents, i.status
from {{ ref('fct_invoices') }} i
left join {{ ref('fct_payments') }} p
    on p.invoice_id = i.invoice_id
   and p.status = 'succeeded'
   and p.amount_cents = i.amount_cents
where i.status = 'paid'
  and p.payment_id is null
