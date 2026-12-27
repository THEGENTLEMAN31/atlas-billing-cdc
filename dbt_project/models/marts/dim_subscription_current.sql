-- Current version of each subscription, derived from the Type-2 snapshot.
select
    subscription_id,
    customer_id,
    plan_id,
    status,
    seat_count,
    started_at,
    updated_at,
    dbt_scd_id,
    dbt_valid_from,
    dbt_valid_to,
    true as is_current
from {{ ref('dim_subscription_scd2') }}
where dbt_valid_to is null
