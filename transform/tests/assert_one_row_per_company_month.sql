-- Fails if any company appears more than once in the same month.
select month, company, count(*) as rows_per_key
from {{ ref('fct_production_value_monthly') }}
group by month, company
having count(*) > 1
