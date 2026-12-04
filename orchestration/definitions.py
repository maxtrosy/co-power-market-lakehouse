"""Daily incremental and manually triggered full XM assets."""

import json
from datetime import date

from dagster import (
    AssetCheckResult,
    AssetExecutionContext,
    DailyPartitionsDefinition,
    Definitions,
    ScheduleDefinition,
    asset,
    asset_check,
    define_asset_job,
)

from copower.ingest.xm import load_metrics
from copower.lakehouse import build_silver
from copower.quality.checks import validate_snapshot
from copower.settings import settings


@asset(description="Fetch catalog-selected XM data and write raw request windows to bronze.")
def xm_bronze(context: AssetExecutionContext) -> dict[str, int]:
    """Load a recent incremental window for the daily schedule."""
    counts = load_metrics(incremental=True, end=date.today())
    context.add_output_metadata({"metric_counts": str(counts)})
    return counts


@asset(
    partitions_def=DailyPartitionsDefinition(start_date="2015-01-01"),
    description="Backfill one selected Colombia calendar day from the XM API.",
)
def xm_backfill_day(context: AssetExecutionContext) -> dict[str, int]:
    """Partitioned historical load, useful for selecting a backfill date range in Dagster."""
    partition_date = date.fromisoformat(context.partition_key)
    return load_metrics(start=partition_date, end=partition_date)


@asset(deps=[xm_bronze], description="Normalize events and idempotently upsert Delta silver.")
def silver_market_events(context: AssetExecutionContext) -> int:
    """Build silver Delta from all currently landed bronze windows."""
    rows = build_silver()
    context.add_output_metadata({"row_count": rows, "delta_table": "silver/market_events"})
    return rows


daily_job = define_asset_job(
    "daily_market_incremental", selection=[xm_bronze, silver_market_events]
)
daily_schedule = ScheduleDefinition(
    job=daily_job, cron_schedule="0 7 * * *", execution_timezone="America/Bogota"
)


@asset_check(asset=silver_market_events, blocking=True)
def silver_data_quality() -> AssetCheckResult:
    """Expose unique-key, range and hourly completeness checks in the Dagster UI."""
    parquet = settings.data_dir / "lakehouse" / "silver_parquet" / "market_events.parquet"
    if not parquet.exists():
        report = {"passed": False, "reason": "silver parquet snapshot is missing"}
        quality_path = settings.data_dir / "data_quality.json"
        quality_path.parent.mkdir(parents=True, exist_ok=True)
        quality_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
        return AssetCheckResult(passed=False, metadata=report)
    report = validate_snapshot(parquet)
    quality_path = settings.data_dir / "data_quality.json"
    quality_path.parent.mkdir(parents=True, exist_ok=True)
    quality_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    metadata = {
        key: json.dumps(value) if not isinstance(value, str) else value
        for key, value in report.items()
        if key != "passed"
    }
    return AssetCheckResult(passed=report["passed"], metadata=metadata)


defs = Definitions(
    assets=[xm_bronze, xm_backfill_day, silver_market_events],
    asset_checks=[silver_data_quality],
    schedules=[daily_schedule],
)
