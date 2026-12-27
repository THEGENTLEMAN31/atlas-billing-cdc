select
    invoice_id,
    subscription_id,
    period_start,
    period_end,
    amount_cents,
    status,
    issued_at,
    source_ts_ms
from {{ source('silver', 'invoices') }}
