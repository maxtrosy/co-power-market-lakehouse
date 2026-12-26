select
    make_date(cast(year as integer), cast(month as integer), 1) as month,
    cast(season as varchar) as season,
    cast(oni as double) as oni_c,
    cast(enso_phase as varchar) as enso_phase
from read_csv_auto('{{ env_var("ONI_FILE", "data/lakehouse/silver/oni.csv") }}')
