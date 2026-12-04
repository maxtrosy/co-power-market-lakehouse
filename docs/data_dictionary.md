# Data dictionary

## Verification snapshot

Verified live against the XM API on 2026-12-03. The catalog is fetched from `POST https://servapibi.xm.com.co/Lists` with `{"MetricId":"ListadoMetricas"}`. Catalog rows provide `MetricId`, `MetricName`, `Entity`, `MaxDays`, `Type`, `Url`, `Filter`, `MetricUnits`, and `MetricDescription`. The code reads the catalog each run and selects the entity listed below; these IDs are not guessed from labels.

| MetricId | Catalog name | Entity | Type | Catalog unit | Project use |
|---|---|---|---|---|---|
| `PrecBolsNaci` | Precio Bolsa Nacional por Sistema | Sistema | HourlyEntities | COP/kWh | National spot price |
| `DemaCome` | Demanda Comercial por Sistema | Sistema | HourlyEntities | kWh | National commercial demand |
| `Gene` | Generación por Recurso | Recurso | HourlyEntities | kWh | Resource generation; resource type enrichment remains future work |
| `VoluUtilDiarEner` | Volumen Útil diario Energía por Embalse | Embalse | DailyEntities | kWh | Reservoir useful energy volume |
| `PorcVoluUtilDiar` | Volumen Útil diario % por Sistema | Sistema | DailyEntities | % | Aggregate reservoir percentage |
| `AporEner` | Aportes Energía por Rio | Rio | DailyEntities | kWh | River inflow energy |
| `AporEnerMediHist` | Aportes Media Histórica Energía por Rio | Rio | DailyEntities | kWh | Historical river inflow comparison |

The catalog reports `MaxDays=31` for these metrics. Hourly responses have `Items[]` containing `Date` and `HourlyEntities[]`; hourly `Values` contain `code` and string-valued `Hour01` through `Hour24`. Daily responses use `DailyEntities[]` with entity `Id`, `Name`, and numeric `Value`. An observed spot-price sample returned decimals such as `1061.14694`; demand and generation values were in kWh. The client preserves the API unit rather than silently converting it.

For generation, `ListadoRecursos` with `Entity=Sistema` is queried through `Lists`. The observed `Values` fields include `Code`, `Name`, `Type`, `EnerSource`, `Disp`, `RecType`, `CompanyCode`, `OperStartdate`, and `State`. Silver maps resource codes to names and technology families from `Type`; this is a current catalog snapshot and may not represent historic resource classifications. The inspected system demand catalog entry is national (`Entity=Sistema`); this project does not infer regional demand from it.

All event times are interpreted as Colombia civil time, UTC−05:00 year-round (no daylight-saving clock changes), then stored with an explicit `-05:00` offset. Hour01 maps to 00:00 and Hour24 maps to 23:00 on the returned `Date`. Daily values are anchored to local midnight. Raw kWh values are converted to GWh in silver (divide by 1,000,000); prices stay in COP/kWh and percentages stay in %. Missing hourly fields are omitted; completeness checks can flag the resulting missing hour indexes.

XM serves historical data through pull endpoints, not a public real-time push feed. Kafka data in this project is a replay of previously landed records. Endpoint availability, corrections and historical coverage can vary. Each bronze file retains the raw response, exact request dates, catalog row and retrieval timestamp.

## External sources

- [XM API portal](https://servapibi.xm.com.co/) and [official `pydataxm` repository](https://github.com/EquipoAnaliticaXM/API_XM).
- [NOAA CPC ONI v6 table](https://www.cpc.ncep.noaa.gov/products/analysis_monitoring/enso/oni/v6/). NOAA defines ONI as the three-month running Niño 3.4 SST anomaly; its historical warm/cold episode classification requires the ±0.5°C threshold for at least five consecutive overlapping seasons. The metric is seasonal, not a monthly independent observation.
- NOAA CPC now refers to RONI for official ENSO monitoring; ONI remains the historical index requested for this market analysis. Its historical values may be updated after initial publication.
- Colombia public holidays are sourced from the [`holidays` Python package](https://pypi.org/project/holidays/) (`country_holidays("CO")`); holiday enrichment is used in the analysis layer when enabled.
