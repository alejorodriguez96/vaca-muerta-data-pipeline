select month, company, count(*) as rows_per_key
from {{ ref('fct_production_value_monthly') }}
group by month, company
having count(*) > 1
