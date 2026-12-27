select
    subscription_id,
    customer_id,
    plan_id,
    status,
    seat_count,
    started_at,
    updated_at,
    source_ts_ms
from {{ source('silver', 'subscriptions') }}
