{% snapshot dim_subscription_scd2 %}
{{
    config(
        target_schema=target.schema,
        unique_key='subscription_id',
        strategy='timestamp',
        updated_at='updated_at',
        file_format='iceberg',
        table_type='iceberg',
        invalidate_hard_deletes=false
    )
}}
select
    subscription_id,
    customer_id,
    plan_id,
    status,
    seat_count,
    started_at,
    updated_at
from {{ source('silver', 'subscriptions') }}
{% endsnapshot %}
