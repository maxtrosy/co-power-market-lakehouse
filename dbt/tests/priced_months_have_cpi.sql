select month
from {{ ref('agg_monthly_price_vs_enso') }}
where mean_real_spot_price_cop_kwh is null
    and month <= (select max(month) from {{ ref('cpi_monthly') }})
