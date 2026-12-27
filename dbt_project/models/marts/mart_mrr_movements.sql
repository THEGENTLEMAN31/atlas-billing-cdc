-- MRR movements (new, expansion, contraction, churn) derived from consecutive
-- SCD Type 2 versions of each subscription.
with versions as (
    select
        s.subscription_id,
        s.plan_id,
        s.status,
        s.dbt_valid_from,
        p.monthly_price_cents * s.seat_count as mrr_cents
    from {{ ref('dim_subscription_scd2') }} s
    join {{ ref('dim_plan') }} p
        on p.plan_id = s.plan_id
),
ordered as (
    select
        subscription_id,
        status,
        dbt_valid_from,
        mrr_cents,
        lag(status) over (partition by subscription_id order by dbt_valid_from) as prev_status,
        lag(mrr_cents) over (partition by subscription_id order by dbt_valid_from) as prev_mrr_cents,
        row_number() over (partition by subscription_id order by dbt_valid_from) as rn
    from versions
),
classified as (
    select
        *,
        case
            when status = 'active' and (rn = 1 or prev_status <> 'active') then 'new'
            when prev_status in ('active', 'past_due') and status = 'canceled' then 'churn'
            when prev_status = 'active' and status = 'active' and mrr_cents > prev_mrr_cents then 'expansion'
            when prev_status = 'active' and status = 'active' and mrr_cents < prev_mrr_cents then 'contraction'
            else 'other'
        end as movement_type
    from ordered
)
select
    cast(dbt_valid_from as date) as movement_date,
    movement_type,
    count(*) as subscription_events,
    sum(
        case movement_type
            when 'new' then mrr_cents - coalesce(prev_mrr_cents, 0)
            when 'expansion' then mrr_cents - coalesce(prev_mrr_cents, 0)
            when 'contraction' then mrr_cents - coalesce(prev_mrr_cents, 0)
            when 'churn' then -coalesce(prev_mrr_cents, mrr_cents)
            else 0
        end
    ) as mrr_delta_cents
from classified
where movement_type <> 'other'
group by 1, 2
