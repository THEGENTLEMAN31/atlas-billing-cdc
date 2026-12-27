-- Sanity: MRR and past-due amounts must never be negative.
select metric_date, plan_id, mrr_cents, past_due_mrr_cents
from {{ ref('mart_mrr_daily') }}
where mrr_cents < 0
   or past_due_mrr_cents < 0
