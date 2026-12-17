select
    date,
    rate as usd_ars,
    extracted_at
from {{ source('raw', 'raw_bcra_usd') }}
where currency = 'USD'
