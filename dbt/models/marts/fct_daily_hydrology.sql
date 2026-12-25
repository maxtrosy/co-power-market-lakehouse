with system_level as (
    select
        event_date,
        sum(value) filter (where metric = 'VoluUtilDiarEner') as reservoir_energy_gwh,
        max(value) filter (where metric = 'PorcVoluUtilDiar') as reservoir_pct
    from {{ ref('stg_market_events') }}
    where metric in ('VoluUtilDiarEner', 'PorcVoluUtilDiar')
    group by event_date
),

rivers as (
    select
        event_date,
        entity_id,
        max(value) filter (where metric = 'AporEner') as inflow_gwh,
        max(value) filter (where metric = 'AporEnerMediHist') as normal_gwh
    from {{ ref('stg_market_events') }}
    where metric in ('AporEner', 'AporEnerMediHist')
    group by event_date, entity_id
),

inflows as (
    -- Some rivers miss a day in one of the two series. Only the ones present in both can be
    -- compared, otherwise a missing report would look like a drought.
    select
        event_date,
        sum(inflow_gwh) as inflow_gwh,
        sum(inflow_gwh) filter (where normal_gwh is not null) as comparable_inflow_gwh,
        sum(normal_gwh) filter (where inflow_gwh is not null) as comparable_normal_gwh
    from rivers
    group by event_date
)

select
    event_date,
    system_level.reservoir_energy_gwh,
    system_level.reservoir_pct,
    inflows.inflow_gwh,
    inflows.comparable_inflow_gwh,
    inflows.comparable_normal_gwh,
    100 * inflows.comparable_inflow_gwh / nullif(inflows.comparable_normal_gwh, 0)
        as inflow_pct_of_normal
from system_level
full join inflows using (event_date)
