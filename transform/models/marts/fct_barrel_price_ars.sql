-- Only days with both prices: BCRA follows Argentine holidays and
-- Brent follows US and UK ones.
select
    brent.date,
    brent.brent_usd,
    usd.usd_ars,
    brent.brent_usd * usd.usd_ars as brent_ars
from {{ ref('stg_eia_brent') }} as brent
inner join {{ ref('stg_bcra_usd') }} as usd
    on brent.date = usd.date
