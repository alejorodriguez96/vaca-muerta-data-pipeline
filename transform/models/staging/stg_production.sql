select
    date as production_month,
    well_id,
    company,
    field,
    well_status,
    well_type,
    oil_m3,
    oil_m3 * {{ var('bbl_per_m3') }} as oil_bbl,
    gas_thousand_m3,
    water_m3,
    published_on
from {{ source('raw', 'raw_production') }}
