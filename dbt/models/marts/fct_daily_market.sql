with daily as (
    select
        event_date,
        avg(spot_price_cop_kwh) as spot_price_cop_kwh,
        sum(commercial_demand_gwh) as commercial_demand_gwh,
        bool_or(is_demand_preliminary) as is_demand_preliminary,
        count(*) filter (where is_price_spike) as price_spike_hours
    from {{ ref('fct_hourly_market') }}
    group by event_date
)

select
    daily.event_date,
    daily.spot_price_cop_kwh,
    daily.spot_price_cop_kwh * deflator.to_latest_pesos as real_spot_price_cop_kwh,
    deflator.pesos_of as real_price_pesos_of,
    daily.commercial_demand_gwh,
    daily.is_demand_preliminary,
    daily.price_spike_hours,
    hydrology.reservoir_energy_gwh,
    hydrology.reservoir_pct,
    hydrology.inflow_pct_of_normal
from daily
left join {{ ref('fct_daily_hydrology') }} as hydrology using (event_date)
left join {{ ref('stg_deflator') }} as deflator
    on deflator.month = date_trunc('month', daily.event_date)
