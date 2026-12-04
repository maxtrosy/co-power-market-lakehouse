{{ config(materialized='table') }}

with monthly_price as (
    select date_trunc('month', event_date)::date as month,
           avg(value) as mean_spot_price_cop_kwh,
           count(*) as hourly_observations
    from {{ ref('stg_market_events') }}
    where metric = 'PrecBolsNaci'
    group by month
), oni as (
    select make_date(cast(year as integer), cast(month as integer), 1) as month,
           cast(oni as double) as oni_c
    from read_csv_auto('{{ env_var("ONI_FILE", "data/lakehouse/silver/oni.csv") }}')
)
select monthly_price.*, oni.oni_c
from monthly_price left join oni using (month)
