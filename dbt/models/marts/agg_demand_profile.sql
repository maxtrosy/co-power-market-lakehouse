{{ config(materialized='table') }}

select hour, dayofweek(event_date) as weekday, is_holiday, avg(value) as mean_demand_gwh,
       count(*) as observations
from {{ ref('stg_market_events') }}
where metric = 'DemaCome'
group by hour, weekday, is_holiday
