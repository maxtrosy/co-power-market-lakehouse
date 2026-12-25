-- Multiplying a nominal price by `to_latest_pesos` expresses it in pesos of the last CPI month.
select
    month,
    cpi_index,
    max_by(cpi_index, month) over () / cpi_index as to_latest_pesos,
    max(month) over () as pesos_of
from {{ ref('cpi_monthly') }}
