select
    hour,
    dayofweek(event_date) as weekday,
    is_holiday,
    avg(commercial_demand_gwh) as mean_demand_gwh,
    count(*) as observations
from {{ ref('fct_hourly_market') }}
where commercial_demand_gwh is not null and not is_demand_preliminary
group by hour, weekday, is_holiday
