{{ config(materialized='table') }}

select event_date,
       sum(value) filter (where metric = 'VoluUtilDiarEner') as reservoir_volume_gwh,
       max(value) filter (where metric = 'PorcVoluUtilDiar') as reservoir_pct,
       sum(value) filter (where metric = 'AporEner') as inflow_gwh,
       sum(value) filter (where metric = 'AporEnerMediHist') as historical_inflow_gwh
from {{ ref('stg_market_events') }}
where metric in ('VoluUtilDiarEner', 'PorcVoluUtilDiar', 'AporEner', 'AporEnerMediHist')
group by event_date
