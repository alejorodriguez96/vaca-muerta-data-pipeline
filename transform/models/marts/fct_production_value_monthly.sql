-- Production is monthly, so it is valued at the monthly average prices.
-- Only months with prices for the whole chain appear.
with monthly_brent as (
    select
        date_trunc('month', date)::date as month,
        avg(brent_usd) as avg_brent_usd
    from {{ ref('stg_eia_brent') }}
    group by 1
),

monthly_usd as (
    select
        date_trunc('month', date)::date as month,
        avg(usd_ars) as avg_usd_ars
    from {{ ref('stg_bcra_usd') }}
    group by 1
),

production as (
    select
        production_month as month,
        company,
        count(distinct case when oil_m3 > 0 then well_id end) as producing_oil_wells,
        sum(oil_m3) as oil_m3,
        sum(oil_bbl) as oil_bbl,
        sum(gas_thousand_m3) as gas_thousand_m3
    from {{ ref('stg_production') }}
    group by 1, 2
)

select
    production.month,
    production.company,
    production.producing_oil_wells,
    production.oil_m3,
    production.oil_bbl,
    production.gas_thousand_m3,
    monthly_brent.avg_brent_usd,
    monthly_usd.avg_usd_ars,
    production.oil_bbl * monthly_brent.avg_brent_usd as oil_value_usd,
    production.oil_bbl * monthly_brent.avg_brent_usd * monthly_usd.avg_usd_ars as oil_value_ars
from production
inner join monthly_brent
    on production.month = monthly_brent.month
inner join monthly_usd
    on production.month = monthly_usd.month
