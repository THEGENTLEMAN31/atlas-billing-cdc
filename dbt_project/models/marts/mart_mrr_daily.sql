-- Daily MRR aggregated from the Type-2 subscription snapshot and current plan
-- prices. Historical rows remain even after a customer is erased (GDPR op=d),
-- because subscriptions/invoices are not deleted and this model is materialized.
with invoice_dates as (
    select distinct cast(issued_at as date) as metric_date
    from {{ ref('fct_invoices') }}
    union
    select current_date as metric_date
),
date_spine as (
    select metric_date from invoice_dates
),
plans as (
    select plan_id, monthly_price_cents
    from {{ ref('dim_plan') }}
),
versions as (
    select
        subscription_id,
        plan_id,
        status,
        seat_count,
        cast(dbt_valid_from as date) as valid_from_date,
        case
            when dbt_valid_to is null then date '9999-12-31'
            else cast(dbt_valid_to as date)
        end as valid_to_date
    from {{ ref('dim_subscription_scd2') }}
),
daily as (
    select
        d.metric_date,
        v.plan_id,
        v.status,
        v.subscription_id,
        p.monthly_price_cents * v.seat_count as mrr_cents
    from date_spine d
    join versions v
        on d.metric_date >= v.valid_from_date
       and d.metric_date < v.valid_to_date
    join plans p
        on p.plan_id = v.plan_id
)
select
    metric_date,
    plan_id,
    sum(case when status = 'active' then mrr_cents else 0 end) as mrr_cents,
    count(distinct case when status = 'active' then subscription_id end) as active_subscriptions,
    sum(case when status = 'past_due' then mrr_cents else 0 end) as past_due_mrr_cents,
    count(distinct case when status = 'past_due' then subscription_id end) as past_due_subscriptions
from daily
group by metric_date, plan_id
