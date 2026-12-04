# Colombian power-market lakehouse

A local-first batch and streaming portfolio project for Colombia's wholesale electricity market. It ingests public historical data from XM, stores raw responses in bronze, normalizes events into Delta Lake silver, exposes gold marts through dbt-duckdb, and can replay historical hourly events through Redpanda.

XM publishes pull APIs, not a public real-time market push feed. The Kafka path is explicitly a replay simulation. The analysis is descriptive: correlations between hydrology, ENSO and prices do not establish causation.

## Architecture

```mermaid
flowchart LR
  XM[XM API] --> B[Catalog-driven chunked batch]
  NOAA[NOAA CPC ONI] --> A[Analysis inputs]
  B --> BJ[Bronze raw JSON + request metadata]
  BJ --> S[Delta Lake silver on MinIO]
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

## Sources and verified metrics

The XM metric catalog is discovered at runtime. At the verification snapshot (2026-12-03), the metrics and observed schemas are documented in [the data dictionary](docs/data_dictionary.md). The selected IDs are `PrecBolsNaci`, `DemaCome`, `Gene`, `VoluUtilDiarEner`, `PorcVoluUtilDiar`, `AporEner`, and `AporEnerMediHist`. Catalog request windows are capped at 31 days for these metrics. NOAA CPC ONI v6 marks the 2014–16 and 2023–24 warm episodes using a +0.5°C threshold across at least five overlapping seasons. The ONI page notes that official ENSO monitoring now uses RONI; this project retains ONI for the requested historical comparison.

See [XM's API portal](https://servapibi.xm.com.co/), [XM's `pydataxm` repository](https://github.com/EquipoAnaliticaXM/API_XM), and [NOAA's ONI page](https://www.cpc.ncep.noaa.gov/products/analysis_monitoring/enso/oni/v6/). Respect each source's terms and availability. This repository does not redistribute large raw source extracts.

## Run locally

Requirements: Docker with Compose, Python 3.12, and [uv](https://docs.astral.sh/uv/). The base stack targets a 16 GB laptop; Spark starts only with its Compose profile.

```bash
cp .env.example .env
uv sync --all-extras
make up
make backfill
make transform
uv run copower analyze
uv run dbt build --project-dir dbt --profiles-dir dbt
uv run dbt docs generate --project-dir dbt --profiles-dir dbt
make test
make dashboard
```

`make up` starts Redpanda (including Schema Registry), MinIO, PostgreSQL for Dagster metadata, and Dagster. MinIO uses a development-only default credential; change it in `.env` before exposing services outside localhost. Backfill defaults to 2015-01-01 through today and chunks every request to the live catalog limit. A full historical pull entails many requests and can take a while; test a small window first:

`uv run dbt docs generate --project-dir dbt --profiles-dir dbt` creates the dbt docs site in `dbt/target`; serve it with `uv run dbt docs serve --project-dir dbt --profiles-dir dbt`.

```bash
uv run copower backfill --start 2023-10-01 --end 2023-10-07
```

Then, in another terminal:

```bash
make transform
uv run copower analyze
uv run dbt build --project-dir dbt --profiles-dir dbt
uv run dbt docs generate --project-dir dbt --profiles-dir dbt
make stream
```

Dagster UI: http://localhost:3000. Redpanda Kafka: localhost:19092. Schema Registry: http://localhost:18081. MinIO console: http://localhost:9001. Streamlit: `make dashboard` at http://localhost:8501. To run the optional Spark compaction job, start it with `docker compose --profile spark up -d spark`, then run `docker compose --profile spark exec spark /opt/spark/bin/spark-submit --master local[*] /opt/spark/jobs/silver_transform.py`.

## Results

No complete backfill or forecast run is included in this initial repository state, so this README intentionally reports no market findings or performance scores. Run the commands above and record outputs generated from actual data before publishing numeric results. `data/` is ignored by Git. The load audit records successful and failed metric windows.

## Limitations and next steps

- XM is a historical pull API; replay is not real-time market data.
- API history, metric availability and corrected values can change. Keep the captured catalog and request metadata with each load.
- Some resource technology and regional dimensions need enrichment from additional XM catalogs before generation mix or region-level analysis is defensible.
- ONI is seasonal and overlapping, so lag/correlation interpretations must account for that structure.
- Local containers are not a production cluster. Cloud storage, credentials, monitoring, CI deployment and workload scaling need production configuration.

Next work: complete an end-to-end pilot backfill, add API/schema fixture tests, materialize measured ENSO and forecast plots, enrich resource technologies, run the consumer with the registered contract and dead-letter routing, and publish measured row counts and quality results.

## License

MIT; see [LICENSE](LICENSE).
