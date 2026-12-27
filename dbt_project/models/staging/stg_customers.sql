-- SELECT * keeps the model forward-compatible with Iceberg schema evolution
-- (e.g. a new promo_code column added via live ALTER TABLE in chaos scenario 2).
select *
from {{ source('silver', 'customers') }}
