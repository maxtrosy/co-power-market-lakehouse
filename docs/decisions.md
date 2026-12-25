# Architecture decisions

## ADR 001: Delta Lake

Use Delta Lake with delta-rs for local-friendly writes and key-based merge/upsert. In Docker, the Delta table URI points at the MinIO S3 endpoint; raw JSON is retained as bronze and also uploaded to the bucket. A Parquet snapshot is exported for dbt-duckdb. This keeps the transaction log and table snapshots in Delta while making local analytics straightforward.

## ADR 002: Redpanda

Use Redpanda's Kafka-compatible broker and built-in Schema Registry. It has a smaller local footprint than a multi-broker Kafka installation and keeps the stream contract API available on the same service.

## ADR 003: Dagster

Use Dagster assets and a daily schedule because the pipeline is asset-oriented and its UI exposes materialization history and checks. Airflow would add more service and operator configuration for this portfolio-sized local project.

## ADR 004: DuckDB for gold

Use dbt-duckdb for local analytical marts over a curated Parquet snapshot. A managed cloud warehouse is not required for reproducibility or local development. A BigQuery target can be added later without changing ingestion.

## ADR 005: Partition silver by year, not by day

Silver was first partitioned by metric and event date, which looks natural for daily data. One day of an hourly metric is 24 rows, so 618,265 rows became 26,120 files. Every merge had to open all of them, because the merge condition did not name a partition, and the full build took 44.6 minutes.

Silver is now partitioned by metric and year (72 files). A merge names its partition in the condition, so Delta opens only that one. Bronze windows are read in order and written once per completed metric-year, which keeps memory bounded by one year of one metric.

Consequences:

- Delta cannot change the partitioning of an existing table, so the table has a new path, `silver/market_events_v2`.
- A merge rewrites the whole metric-year. That is a file of about 90 KB today. If `Gene` (generation by plant) is loaded for the whole history, its partitions are far larger and month may be a better level for it.
- `transform` remembers which bronze files it has merged, by size and modification time, in `_processed_windows.json`. The file is written after the merges, so a crash repeats work instead of skipping it. It also stores the table id, so a table rebuilt elsewhere does not inherit a wrong state.

`tests/test_transform.py::test_delta_append_merges_a_new_schema_field` demonstrates a Delta schema change: append a `technology` column with `schema_mode="merge"`; pre-existing rows receive null in the new field.

All local processes use a shared file lock around Delta writes because the MinIO development setup opts into delta-rs S3 unsafe rename behavior. This prevents the Dagster writer and Kafka consumer from writing concurrently on the shared local data volume. It is a local single-writer coordination choice, not a production distributed lock.

## ADR 006: The last download wins

XM publishes recent days incomplete and corrects them later, so the same hour can be in several bronze files. Rows carry `retrieved_at`, and a merge only replaces a value with one downloaded later. The result does not depend on file names or on the order of the runs. Events that arrive without that field can fill an empty hour but never replace a downloaded value.

Incremental loads go back 31 days from the last stored day. That is one or two requests per metric, because the catalog allows 31 days per request. The watermark only advances when the loaded range touches the previous one, so an isolated backfill cannot hide the days in between.

## ADR 007: Errors stop the pipeline, warnings do not

A duplicate key, a missing day or a percentage stored as a fraction means silver is wrong, and gold must not be built on it. XM being late, or still completing yesterday, is normal. Those are reported as warnings, and incomplete days are flagged in gold instead of being dropped.

## ADR 008: Real prices and block bootstrap

Prices in Colombia almost doubled between 2015 and 2026 (DANE's index went from 83.00 to 161.91), so averages over the period mix real changes with inflation. Gold publishes nominal and real prices side by side.

Monthly prices, inflows and the ONI are strongly autocorrelated. A textbook interval would treat 142 months as 142 independent observations. The published intervals resample blocks of 12 consecutive months instead, and the result is also recomputed without each El Niño episode.

## ADR 009: Forecast evaluation

The horizon is one week, and every feature is at least 168 hours old; a test changes the last week of data and checks that no feature moves. The model predicts the logarithm of the ratio to the same hour of the previous week, because trees cannot extrapolate a level they have not seen. The holdout is walked forward with a refit every 182 days. Settings were compared on the period before the holdout only. Two simple references are always reported next to the model, and holidays separately, since that is where the references fail.

## ADR 010: One path to the numbers

Figures, findings and dashboard read the gold marts. Before, the analysis and the dashboard recomputed their own aggregates from silver with pandas, so a fix in one place did not reach the others, and the dashboard retrained the model on every visit.
