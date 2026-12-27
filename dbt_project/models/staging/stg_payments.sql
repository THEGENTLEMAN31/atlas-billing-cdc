select
    payment_id,
    invoice_id,
    amount_cents,
    status,
    attempt_number,
    event_ts,
    source_ts_ms
from {{ source('silver', 'payments') }}
