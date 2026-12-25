-- A unit slip moves values by factors of 100 or 1,000,000, far outside these bounds.
select 'hourly demand (GWh)' as what, timestamp::varchar as at, commercial_demand_gwh as value
from {{ ref('fct_hourly_market') }}
where not is_demand_preliminary and commercial_demand_gwh not between 2 and 25
union all
select 'spot price (COP/kWh)', timestamp::varchar, spot_price_cop_kwh
from {{ ref('fct_hourly_market') }}
where spot_price_cop_kwh not between 1 and 10000
union all
select 'reservoir level (%)', event_date::varchar, reservoir_pct
from {{ ref('fct_daily_hydrology') }}
where reservoir_pct not between 5 and 110
union all
select 'inflows (% of normal)', event_date::varchar, inflow_pct_of_normal
from {{ ref('fct_daily_hydrology') }}
where inflow_pct_of_normal not between 5 and 1000
