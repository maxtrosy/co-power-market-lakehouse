with market as (
    select
        date_trunc('month', event_date)::date as month,
        avg(spot_price_cop_kwh) as mean_spot_price_cop_kwh,
        avg(real_spot_price_cop_kwh) as mean_real_spot_price_cop_kwh,
        any_value(real_price_pesos_of) as real_price_pesos_of,
        avg(reservoir_pct) as mean_reservoir_pct,
        count(*) as days
    from {{ ref('fct_daily_market') }}
    where spot_price_cop_kwh is not null
    group by month
),

inflows as (
    select
        date_trunc('month', event_date)::date as month,
        100 * sum(comparable_inflow_gwh) / nullif(sum(comparable_normal_gwh), 0)
            as inflow_pct_of_normal
    from {{ ref('fct_daily_hydrology') }}
    group by month
)

select
    market.*,
    inflows.inflow_pct_of_normal,
    oni.oni_c,
    oni.enso_phase
from market
left join inflows using (month)
left join {{ ref('stg_oni') }} as oni using (month)
