# Colombian power-market lakehouse

[![CI](https://github.com/maxtrosy/co-power-market-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/maxtrosy/co-power-market-lakehouse/actions/workflows/ci.yml)
![Python 3.12](https://img.shields.io/badge/python-3.12-blue)
![License: MIT](https://img.shields.io/badge/license-MIT-green)

**English** · [Español](README_ES.md)

An end-to-end data engineering project over Colombia's wholesale electricity market. It pulls about 12 years of public data from the XM API, lands raw responses in a **bronze** layer, merges them idempotently into a **Delta Lake silver** table, builds **gold** marts with **dbt-duckdb**, and answers two questions with the result: *how do El Niño episodes line up with spot prices?* and *how well can next week's demand be predicted?*

> XM publishes pull APIs, not a public real-time feed, so the Kafka (Redpanda) path is an explicit **replay** of historical events. All findings below are descriptive correlations, not causal claims.

## Results from a real run

Data downloaded on 2026-12-03/04 and processed on 2026-12-25 with the commands in [Reproduce the run](#reproduce-the-run). Raw numbers are in [`docs/analysis_results.json`](docs/analysis_results.json).

| Stage | Measured result |
|---|---|
| Ingestion | 846 catalog-bounded request windows (≤31 days each) for 6 metrics, 2015-01-01 → 2026-11-30, **0 failed windows**, 8 min 14 s |
| Bronze | 48 MB of raw JSON with request metadata, run id and retrieval timestamp |
| Silver (Delta Lake) | **618,265 events**, 0 duplicate natural keys (`metric, timestamp, entity_id`), 0 missing days, built in **15 seconds** |
| Gold (dbt-duckdb) | 8 models, 1 seed and 25 data tests: `dbt build` with 0 errors |
| Code quality | 46 pytest tests, ruff, mypy (strict on `src/`), GitHub Actions CI |

Silver rows by metric: hourly spot price `PrecBolsNaci` 104,448 · hourly demand `DemaCome` 104,448 · river inflows `AporEner` 148,252 and their historical mean `AporEnerMediHist` 155,915 · reservoir useful energy by reservoir `VoluUtilDiarEner` 100,850 · system reservoir level `PorcVoluUtilDiar` 4,352.

### 1. From 45 minutes to seconds

The first version partitioned silver by metric and **day** and ran one `MERGE` per downloaded window. A day of an hourly metric is 24 rows, so the table ended up as 26,120 files of about 24 rows, and no merge could skip any of them: the last one scanned 26,100 files to insert 288 rows. It also merged the whole history again every day.

| | First version | Now |
|---|---|---|
| Partitioning | metric, day | metric, year |
| Full build from bronze | 44.6 min (846 merges) | **15 s** (one commit) |
| Daily run | the whole history again | only new or changed windows; one corrected window takes **1 to 1.5 s** |
| Files in the current version | 26,120 | **72** |
| Size on disk | 236 MB | **6.2 MB** |

The first column comes from the original table's own transaction log. The second was measured in a container limited to three CPU cores, where the first version was no faster (545 merges took 33 minutes). The two versions hold the same 618,265 rows; the only value that changed is the reservoir percentage, whose unit was wrong (see [What was wrong before](#what-was-wrong-before)).

### 2. El Niño and the spot price

![Monthly mean real spot price and ONI](docs/img/monthly-price-oni.png)

Prices are in **constant pesos of November 2026**, deflated with DANE's CPI.

- Over 142 months the real spot price and NOAA's Oceanic Niño Index have a Pearson correlation of **r = 0.58, with a 95% interval of 0.17 to 0.76**. The interval is wide because consecutive months are alike and the period only holds five warm episodes; it comes from resampling 12-month blocks. In nominal pesos r is 0.51, so inflation was hiding part of the relationship, not creating it.
- It does not hang on one episode: leaving out each El Niño in turn gives between 0.46 and 0.61.
- The data are consistent with the physical explanation. In a country that runs largely on hydropower, El Niño comes with dry rivers (ONI vs inflows **r = −0.53**, and −0.66 three months later), and dry rivers come with high prices (inflows vs price **r = −0.63**).

| ENSO phase | Months | Mean real price | Median real price | River inflows |
|---|---|---|---|---|
| Warm (El Niño) | 52 | **625 COP/kWh** | 538 | 77% of normal |
| Neutral | 59 | 321 COP/kWh | 233 | 104% of normal |
| Cold (La Niña) | 31 | 272 COP/kWh | 244 | 110% of normal |

This describes twelve years of data. It is not a causal estimate, and one of the two highest monthly prices (October 2024) happened with a neutral ONI.

### 3. Reservoirs and price

![Daily price by reservoir level](docs/img/reservoir-vs-price.png)

Over 4,352 days the relationship is real but loose (Spearman **−0.34** between the real price and the reservoir level in percent). The median price goes from 515 COP/kWh when reservoirs are below 40% to 170 COP/kWh when they are above 80%, with a wide spread at every level. River inflows follow the price more closely than stored water does (monthly r = −0.63 against −0.32).

### 4. Demand one week ahead

Hourly national demand predicted with data at least 168 hours old, on 20,904 hours from July 2024 to November 2026 that the model had never seen. It is refitted every 182 days with what was known by then.

| Method | MAE (GWh) | Error, all hours | Error, public holidays |
|---|---|---|---|
| Same hour, previous week | 0.328 | 3.4% | 10.7% |
| Mean of the same hour in the last 4 weeks | 0.315 | 3.3% | 11.2% |
| **Gradient boosting on lags, level and calendar** | **0.215** | **2.2%** | **2.8%** |

The model makes 35% less absolute error than the weekly reference. Public holidays are 5% of the hours and 30% of that gain; the rest comes from ordinary days. The first version of this project reported the opposite, a model that lost badly (17.2% against 3.8%). It only saw calendar features, so it could not follow demand that grew about 27% between 2015 and 2025. This one predicts the ratio to the same hour of the previous week, which carries the current level. Its settings were chosen using only data from February 2022 to July 2024.

### What was wrong before

Reviewing the first version turned up errors that its checks could not see. Each one now has a test.

- **Skipped days.** An incremental load started two days before *today*, not where the data stopped. After two months without running it would have requested three days and moved its bookmark past the gap.
- **Half-published days.** On 4 December XM had published all 24 hours of 30 November, but only about a quarter of a normal day's demand. A two-day re-read would never have corrected it. Loads now go back 31 days, and incomplete days are flagged and left out of the forecast. That single day also inflated the published error of the weekly reference from 3.4% to 3.8%.
- **Units.** Marts named GWh columns `_kwh`, and the reservoir percentage was stored as a fraction (0.67) labelled `%`, because XM's catalog says "%" and the API returns fractions.
- **Old files beating new ones.** Bronze windows were applied in file-name order, so an old daily file could overwrite a newer monthly reload. Rows now carry their download time and the latest one wins.
- **Valid messages in the dead-letter topic.** A failed table write was handled as if the Kafka message were broken.

## Architecture

```mermaid
flowchart LR
  XM[XM API] --> B[Catalog-driven chunked batch]
  NOAA[NOAA CPC ONI] --> A[ONI series with episodes]
  B --> BJ[Bronze raw JSON + request metadata]
  BJ --> S[Delta Lake silver: local or MinIO]
  S --> P[Curated Parquet snapshot]
  P --> Q{Quality checks}
  Q --> G[dbt-duckdb gold marts]
  A --> G
  CPI[DANE CPI seed] --> G
  G --> F[Findings and demand forecast]
  G --> D[Streamlit dashboard]
  BJ --> R[Replay producer]
  R --> K[Redpanda Kafka + Schema Registry]
  K --> C[Idempotent event consumer]
  C --> S
  O[Dagster daily job] --> B
  O --> S
  O --> G
```

| Layer | What it does | Code |
|---|---|---|
| Ingestion | Reads XM's live metric catalog (`ListadoMetricas`), splits every request into windows within the catalog's `MaxDays`, retries network, 429 and 5xx errors with exponential backoff, and writes a load audit. Incremental loads resume from a per-metric watermark and re-read the last 31 days | [`src/copower/ingest/xm.py`](src/copower/ingest/xm.py) |
| Bronze | One raw JSON file per metric window, with run id, request window and retrieval time; optional upload to MinIO | `data/lakehouse/bronze/` |
| Silver | Normalizes hourly and daily payloads to one typed schema in GWh, percent and COP/kWh. The first build is one commit; later runs `MERGE` only new or changed windows, one partition at a time, then compact and vacuum | [`src/copower/lakehouse.py`](src/copower/lakehouse.py), [`src/copower/transform.py`](src/copower/transform.py) |
| Quality | Keys, ranges, complete hours, missing days and percentages stored as fractions stop the pipeline. Late data and half-published days only warn | [`src/copower/quality/checks.py`](src/copower/quality/checks.py) |
| Gold | dbt-duckdb hourly and daily market facts, hydrology, demand profile and monthly price-vs-ENSO marts, in nominal and constant pesos, with unit and plausibility tests | [`dbt/`](dbt/) |
| Streaming | Replays historical hourly events into Redpanda against a JSON Schema contract; the consumer merges them into the same silver table and commits offsets after the write | [`src/copower/streaming/`](src/copower/streaming/) |
| Orchestration | Dagster assets and a daily job from XM to gold, with a blocking quality check | [`orchestration/definitions.py`](orchestration/definitions.py) |
| Analysis | Correlations with block-bootstrap intervals, figures and the week-ahead forecast, all computed from gold | [`src/copower/analysis/`](src/copower/analysis/) |

Design choices (Delta Lake, Redpanda, Dagster, DuckDB, table layout, corrections from XM, real prices, forecast evaluation) are recorded as ADRs in [`docs/decisions.md`](docs/decisions.md). Metric IDs, entities, units and observed schemas are in [`docs/data_dictionary.md`](docs/data_dictionary.md).

## Reproduce the run

Requirements: Python 3.12 and [uv](https://docs.astral.sh/uv/). Docker is optional; without it the lakehouse lives on the local filesystem (`LAKEHOUSE_URI=./data/lakehouse`, the default).

```bash
uv sync --all-extras
uv run copower backfill --start 2015-01-01 --end 2026-11-30 \
  --metrics PrecBolsNaci DemaCome PorcVoluUtilDiar VoluUtilDiarEner AporEner AporEnerMediHist
uv run copower transform        # bronze -> Delta silver -> Parquet snapshot
uv run copower check            # quality report; fails if silver is wrong
uv run copower oni              # NOAA's Oceanic Niño Index
uv run copower gold             # dbt build: marts and data tests
uv run copower analyze          # figures, docs/analysis_results.json and next week's forecast
uv run pytest
```

Try a one-week window first (`--start 2023-10-01 --end 2023-10-07`); `analyze` needs at least two years. After the first backfill, `make pipeline` runs every step on what is new, and `copower transform --full` rebuilds silver from bronze.

Coming from the first version: silver now lives in `silver/market_events_v2`, because Delta cannot change the partitioning of an existing table. The next `transform` builds it from bronze, and the old `silver/market_events` folder can be deleted.

### Full stack with Docker

```bash
cp .env.example .env
make up          # Redpanda + Schema Registry, MinIO, PostgreSQL for Dagster, Dagster
make backfill
make pipeline    # the same steps the daily Dagster job runs, plus the analysis
make stream      # replay historical hourly events through Kafka
make dashboard   # Streamlit at http://localhost:8501
```

Dagster UI: http://localhost:3000 · Redpanda: localhost:19092 · Schema Registry: http://localhost:18081 · MinIO console: http://localhost:9001. MinIO ships with a development-only credential; change it in `.env` before exposing anything beyond localhost. An optional Spark master for `spark_jobs/` starts with `docker compose --profile spark up -d spark`.

The measured run above used local storage, without the Docker stack. The consumer is unit-tested with a fake broker; MinIO, Redpanda and the Spark job have not been run end to end with this version.

## Project structure

```
src/copower/
  ingest/xm.py          XM catalog, bounded windows, retries, bronze landing, audit, watermarks
  transform.py          payload normalization, units, deduplication, resource enrichment
  lakehouse.py          Delta Lake builds, partition merges, maintenance, Parquet snapshot
  quality/checks.py     data-quality errors and warnings
  gold.py               runs dbt on the current snapshot
  streaming/            replay producer, consumer, JSON Schema contract
  analysis/             ONI, statistics, forecast, figures
  cli.py                copower backfill | update | transform | check | oni | gold | analyze | ...
dbt/                    staging and marts models, CPI seed, data tests, exposures
orchestration/          Dagster definitions
app/dashboard.py        Streamlit dashboard over the gold marts
spark_jobs/             optional Spark read of the snapshot
tests/                  unit tests and a bronze -> silver -> gold run on synthetic data
docs/                   ADRs, data dictionary, measured results and figures
```

## Sources

[XM API portal](https://servapibi.xm.com.co/) · [XM's `pydataxm` repository](https://github.com/EquipoAnaliticaXM/API_XM) · [NOAA CPC ONI v6](https://www.cpc.ncep.noaa.gov/products/analysis_monitoring/enso/oni/v6/) · [DANE, consumer price index](https://www.dane.gov.co/index.php/estadisticas-por-tema/precios-y-costos/indice-de-precios-al-consumidor-ipc/ipc-informacion-tecnica) (series de empalme, total nacional). NOAA notes that official ENSO monitoring now uses RONI; this project keeps ONI for the historical comparison. Respect each source's terms; `data/` is ignored by Git and no raw extracts are redistributed.

## Limitations and next steps

- XM is a historical pull API; the Kafka path replays history and is not real-time market data.
- How long XM keeps correcting a day is an assumption: 31 days covers the case observed here. `XM_REVISION_DAYS` changes it.
- The CPI seed needs one new row a month. Later prices have no real value until it is added.
- The forecast assumes demand is known up to one week before each hour. XM's own delay of several days would shorten that horizon in real use.
- Generation by resource (`Gene`) was left out of the measured run because of its size; generation-mix analysis needs it plus the resource catalog.
- Next: temperature as a forecast feature, and running the Kafka path end to end against Redpanda.

## License

MIT; see [LICENSE](LICENSE).
