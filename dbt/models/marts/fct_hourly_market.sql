with hourly as (
    select
        timestamp,
        event_date,
        hour,
        bool_or(is_holiday) as is_holiday,
        max(value) filter (where metric = 'PrecBolsNaci') as spot_price_cop_kwh,
        max(value) filter (where metric = 'DemaCome') as commercial_demand_gwh,
        sum(value) filter (where metric = 'Gene') as generation_gwh
    from {{ ref('stg_market_events') }}
    where metric in ('PrecBolsNaci', 'DemaCome', 'Gene')
    group by timestamp, event_date, hour
),

daily_demand as (
    select event_date, sum(commercial_demand_gwh) as demand_gwh
    from hourly
    group by event_date
),

publication as (
    -- XM publishes the newest days with all 24 hours but only part of the demand.
    select
        event_date,
        coalesce(
            demand_gwh < {{ var('preliminary_demand_ratio') }} * median(demand_gwh) over (
                order by event_date rows between 28 preceding and 1 preceding
            ),
            false
        ) as is_demand_preliminary
    from daily_demand
),

previous_day as (
    select
        timestamp,
        count(spot_price_cop_kwh) over last_24h as observations,
        avg(spot_price_cop_kwh) over last_24h as mean_price,
        stddev_pop(spot_price_cop_kwh) over last_24h as price_deviation
    from hourly
    window last_24h as (order by timestamp rows between 24 preceding and 1 preceding)
)

select
    hourly.timestamp,
    hourly.event_date,
    hourly.hour,
    hourly.is_holiday,
    hourly.spot_price_cop_kwh,
    hourly.commercial_demand_gwh,
    publication.is_demand_preliminary,
    hourly.generation_gwh,
    case when previous_day.observations = 24 then previous_day.mean_price end as trailing_24h_mean_price,
    coalesce(
        previous_day.observations = 24
        and hourly.spot_price_cop_kwh > previous_day.mean_price + 2 * previous_day.price_deviation,
        false
    ) as is_price_spike
from hourly
inner join publication using (event_date)
inner join previous_day using (timestamp)
