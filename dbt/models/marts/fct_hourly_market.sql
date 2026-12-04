{{ config(materialized='table') }}

select
    timestamp,
    max(value) filter (where metric = 'PrecBolsNaci') as spot_price_cop_kwh,
    max(value) filter (where metric = 'DemaCome') as commercial_demand_kwh,
    sum(value) filter (where metric = 'Gene') as generation_kwh
from {{ ref('stg_market_events') }}
group by timestamp
