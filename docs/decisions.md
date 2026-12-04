# Architecture decisions

## ADR 001: Delta Lake

Use Delta Lake with delta-rs for local-friendly writes and key-based merge/upsert. In Docker, the Delta table URI points at the MinIO S3 endpoint; raw JSON is retained as bronze and also uploaded to the bucket. A Parquet snapshot is exported for dbt-duckdb. This keeps the transaction log and table snapshots in Delta while making local analytics straightforward.

## ADR 002: Redpanda

Use Redpanda's Kafka-compatible broker and built-in Schema Registry. It has a smaller local footprint than a multi-broker Kafka installation and keeps the stream contract API available on the same service.

## ADR 003: Dagster

Use Dagster assets and a daily schedule because the pipeline is asset-oriented and its UI exposes materialization history and checks. Airflow would add more service and operator configuration for this portfolio-sized local project.

## ADR 004: DuckDB for gold

Use dbt-duckdb for local analytical marts over a curated Parquet snapshot. A managed cloud warehouse is not required for reproducibility or local development. A BigQuery target can be added later without changing ingestion.

## ADR 005: Storage layout evolution

Bronze raw response files are partitioned by metric and window-start date. Delta silver is partitioned by metric and event date. `tests/test_transform.py::test_delta_append_merges_a_new_schema_field` demonstrates a Delta schema change: append a `technology` column with `schema_mode="merge"`; pre-existing rows receive null in the new field. Spark compaction outputs a separate partitioned Parquet snapshot, leaving the transaction table authoritative.

All local processes use a shared file lock around Delta writes because the MinIO development setup opts into delta-rs S3 unsafe rename behavior. This prevents the Dagster writer and Kafka consumer from writing concurrently on the shared local data volume. It is a local single-writer coordination choice, not a production distributed lock.
