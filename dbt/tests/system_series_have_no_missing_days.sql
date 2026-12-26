-- A skipped daily load leaves whole days out, which per-day completeness checks cannot see.
with observed as (
    select distinct metric, event_date
    from {{ ref('stg_market_events') }}
    where metric in ('PrecBolsNaci', 'DemaCome', 'PorcVoluUtilDiar')
),

expected as (
    select metric, unnest(generate_series(min(event_date), max(event_date), interval 1 day))::date as event_date
    from observed
    group by metric
)

select metric, event_date
from expected
anti join observed using (metric, event_date)
