# Colombian power-market lakehouse

[![CI](https://github.com/maxtrosy/co-power-market-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/maxtrosy/co-power-market-lakehouse/actions/workflows/ci.yml)
![Python 3.12](https://img.shields.io/badge/python-3.12-blue)
![License: MIT](https://img.shields.io/badge/license-MIT-green)

**English** · [Español](README_ES.md)

An end-to-end data engineering project over Colombia's wholesale electricity market. It pulls about 12 years of public data from the XM API, lands raw responses in a **bronze** layer, merges them idempotently into a **Delta Lake silver** table, builds **gold** marts with **dbt-duckdb**, and asks one question with the result: *how do El Niño episodes line up with spot prices?*

> XM publishes pull APIs, not a public real-time feed, so the Kafka (Redpanda) path is an explicit **replay** of historical events. All findings below are descriptive correlations, not causal claims.

## Results from a real run

Measured on 2026-12-03/04 with the commands in [Reproduce the run](#reproduce-the-run). Raw numbers are in [`docs/analysis_results.json`](docs/analysis_results.json).

| Stage | Measured result |
|---|---|
| Ingestion | 846 catalog-bounded request windows (≤31 days each) for 6 metrics, 2015-01-01 → 2026-11-30, **0 failed windows**, 8 min 14 s |
| Bronze | 48 MB of raw JSON with request metadata, run id and retrieval timestamp |
| Silver (Delta Lake) | **618,265 events**, 0 duplicate natural keys (`metric, timestamp, entity_id`), 0 null values |
| Gold (dbt-duckdb) | 5 models and 6 data tests: `dbt build` PASS=11, ERROR=0 |
| Code quality | 17 pytest tests, ruff, mypy (strict on `src/`), GitHub Actions CI |

Silver rows by metric: hourly spot price `PrecBolsNaci` 104,448 · hourly demand `DemaCome` 104,448 · river inflows `AporEner` 148,252 and their historical mean `AporEnerMediHist` 155,915 · reservoir useful energy by reservoir `VoluUtilDiarEner` 100,850 · system reservoir level `PorcVoluUtilDiar` 4,352.

### 1. El Niño and the spot price

![Monthly mean spot price vs ONI](docs/img/monthly-price-oni.png)

- Over 142 months, the monthly mean spot price and NOAA's Oceanic Niño Index have a Pearson correlation of **r = 0.51** at lag 0. It stays between 0.45 and 0.51 from ONI leading the price by 2 months to ONI lagging it by 2 months, then fades to 0.10–0.25 at ±6 months.
- Grouping months by official ENSO phase (±0.5 °C sustained for at least 5 overlapping seasons): mean price was **441 COP/kWh in warm (El Niño) months** (52 months), 251 in neutral months (59) and 189 in cold (La Niña) months (31).
- Caveats: prices are **nominal** (not inflation-adjusted), the window holds five warm episodes of very different strength (2015–16, 2018–19, 2019–20, 2023–24 and the one under way in 2026), and the largest monthly spike (October 2024) happened under neutral ONI. Treat this as a description of the data, not a causal estimate.

### 2. Reservoirs and price

![Daily reservoir energy vs spot price](docs/img/reservoir-vs-price.png)

Across 4,352 days, total useful reservoir energy and the daily mean spot price have a weak linear correlation (**r = −0.12**). The LOWESS trend is mildly downward, with the highest prices clustered at middle reservoir levels, so a single linear coefficient misses most of the structure.

### 3. Demand forecast baseline

Chronological 80/20 split on hourly national demand (train 83,558 hours; holdout 20,890 hours from 2024-07-13 to 2026-11-30):

| Model | MAE (GWh/h) | MAPE |
|---|---|---|
| Seasonal naive (same hour, previous week) | **0.337** | **3.8%** |
| Gradient boosting on calendar features (hour, weekday, day of year, week, weekend, Colombian holidays) | 1.663 | 17.2% |

The calendar-only model loses clearly to the weekly naive baseline. Annual demand grew about 27% between 2015 and 2025, and a tree model with no lagged or level features cannot extrapolate that trend. The baseline sets the bar for any future model; adding lag and trend features is the next step.

## Architecture

```mermaid
flowchart LR
  XM[XM API] --> B[Catalog-driven chunked batch]
  NOAA[NOAA CPC ONI] --> A[Analysis inputs]
  B --> BJ[Bronze raw JSON + request metadata]
  BJ --> S[Delta Lake silver: local or MinIO]
  S --> P[Curated Parquet snapshot]
  P --> G[dbt-duckdb gold marts]
  P --> D[Streamlit dashboard]
  BJ --> R[Replay producer]
  R --> K[Redpanda Kafka + Schema Registry]
  K --> C[Idempotent event consumer]
  C --> S
  O[Dagster schedule and assets] --> B
  O --> S
```

| Layer | What it does | Code |
|---|---|---|
| Ingestion | Reads XM's live metric catalog (`ListadoMetricas`), splits every request into windows within the catalog's `MaxDays`, retries 429/5xx with exponential backoff, writes a load audit and per-metric watermarks for incremental loads | [`src/copower/ingest/xm.py`](src/copower/ingest/xm.py) |
| Bronze | One raw JSON file per metric window, with run id, request window and retrieval time; optional upload to MinIO | `data/lakehouse/bronze/` |
| Silver | Normalizes hourly and daily payloads to one event schema, then runs a Delta Lake `MERGE` on the natural key under a file lock, so reruns are idempotent | [`src/copower/lakehouse.py`](src/copower/lakehouse.py), [`src/copower/transform.py`](src/copower/transform.py) |
| Gold | dbt-duckdb staging view, hourly market fact, daily hydrology fact, demand profile and monthly price-vs-ENSO marts, with uniqueness and not-null tests | [`dbt/`](dbt/) |
| Streaming | Replays historical hourly events into Redpanda against a JSON Schema contract; the consumer merges them into the same silver table | [`src/copower/streaming/`](src/copower/streaming/) |
| Orchestration | Dagster assets and a daily incremental schedule | [`orchestration/definitions.py`](orchestration/definitions.py) |
| Analysis | ONI scraping and episode labeling, lag correlations, plots and the forecast baseline | [`src/copower/analysis/`](src/copower/analysis/) |

Design choices (Delta Lake vs Iceberg, Redpanda vs Kafka, Dagster vs Airflow, DuckDB, schema evolution) are recorded as ADRs in [`docs/decisions.md`](docs/decisions.md). Metric IDs, entities, units and observed schemas are in [`docs/data_dictionary.md`](docs/data_dictionary.md).

## Reproduce the run

Requirements: Python 3.12 and [uv](https://docs.astral.sh/uv/). Docker is optional; without it the lakehouse lives on the local filesystem (`LAKEHOUSE_URI=./data/lakehouse`, the default).

```bash
uv sync --all-extras
uv run copower backfill --start 2015-01-01 --end 2026-11-30 \
  --metrics PrecBolsNaci DemaCome PorcVoluUtilDiar VoluUtilDiarEner AporEner AporEnerMediHist
uv run copower transform        # bronze -> Delta silver -> Parquet snapshot
uv run copower analyze          # fetches NOAA ONI, writes docs/img/*.png and docs/analysis_results.json
uv run dbt build --project-dir dbt --profiles-dir dbt
uv run pytest
```

Try a one-week window first (`--start 2023-10-01 --end 2023-10-07`). The measured run above used local storage on Windows; the full transform performs one Delta `MERGE` per bronze window (846 merges) and took about 45 minutes.

### Full stack with Docker

```bash
cp .env.example .env
make up          # Redpanda + Schema Registry, MinIO, PostgreSQL for Dagster, Dagster
make backfill
make transform
make stream      # replay historical hourly events through Kafka
make dashboard   # Streamlit at http://localhost:8501
```

Dagster UI: http://localhost:3000 · Redpanda: localhost:19092 · Schema Registry: http://localhost:18081 · MinIO console: http://localhost:9001. MinIO ships with a development-only credential; change it in `.env` before exposing anything beyond localhost. An optional Spark compaction job starts with `docker compose --profile spark up -d spark`.

The Docker stack and the Kafka replay are covered by unit tests and CI, but the measured run above did not use them.

## Project structure

```
src/copower/
  ingest/xm.py          XM catalog, bounded windows, retries, bronze landing, audit, watermarks
  transform.py          payload normalization, deduplication, resource enrichment
  lakehouse.py          Delta Lake MERGE and Parquet snapshot export
  quality/checks.py     data-quality checks
  streaming/            replay producer, consumer, JSON Schema contract
  analysis/             ENSO, correlations, plots, forecast baseline
  cli.py                copower backfill | transform | catalog | analyze | replay | consume
dbt/                    staging and marts models, tests, exposures
orchestration/          Dagster definitions
app/dashboard.py        Streamlit dashboard
spark_jobs/             optional Spark compaction job
tests/                  ingestion, transform, streaming, ENSO and forecast tests
docs/                   ADRs, data dictionary, measured results and plots
```

## Sources

[XM API portal](https://servapibi.xm.com.co/) · [XM's `pydataxm` repository](https://github.com/EquipoAnaliticaXM/API_XM) · [NOAA CPC ONI v6](https://www.cpc.ncep.noaa.gov/products/analysis_monitoring/enso/oni/v6/). NOAA notes that official ENSO monitoring now uses RONI; this project keeps ONI for the historical comparison. Respect each source's terms; `data/` is ignored by Git and no raw extracts are redistributed.

## Limitations and next steps

- XM is a historical pull API; the Kafka path replays history and is not real-time market data.
- XM can revise history, so each load keeps its catalog snapshot and request metadata, and incremental loads re-read the last two days.
- Generation by resource (`Gene`) was left out of the measured run because of its size; generation-mix analysis needs it plus the resource catalog.
- ONI seasons overlap, so neighbouring lags are not independent observations.
- Next: compact and vacuum the Delta table (846 merges left it at 236 MB against a 4.2 MB Parquet snapshot), deflate prices by CPI, add lag and trend features to the forecast, and run the Kafka consumer with dead-letter routing end to end.

## License

MIT; see [LICENSE](LICENSE).
