select
    date,
    price_usd as brent_usd,
    extracted_at
from {{ source('raw', 'raw_eia_brent') }}
where series = 'RBRTE'
