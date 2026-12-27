select
    plan_id,
    name,
    monthly_price_cents,
    billing_cycle,
    is_active,
    updated_at,
    source_ts_ms
from {{ source('silver', 'plans') }}
