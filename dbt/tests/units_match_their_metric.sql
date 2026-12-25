-- Every metric must arrive in the one unit the marts assume.
select metric, unit, count(*) as rows_with_wrong_unit
from {{ ref('stg_market_events') }}
where unit <> case
    when metric = 'PrecBolsNaci' then 'COP/kWh'
    when metric = 'PorcVoluUtilDiar' then '%'
    when metric in ('DemaCome', 'Gene', 'VoluUtilDiarEner', 'AporEner', 'AporEnerMediHist') then 'GWh'
    else unit
end
group by metric, unit
