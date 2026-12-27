-- Business rule: no negative payment, no zero/negative attempt number.
select payment_id, amount_cents, attempt_number
from {{ ref('fct_payments') }}
where amount_cents < 0
   or attempt_number < 1
