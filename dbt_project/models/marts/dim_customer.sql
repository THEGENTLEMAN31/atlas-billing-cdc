-- Current customer dimension. GDPR op=d deletes remove the customer row from
-- Silver, so no residual identifier remains here either. SELECT * lets new
-- Silver columns (e.g. promo_code from schema evolution) flow through on the
-- next dbt run.
select *
from {{ ref('stg_customers') }}
