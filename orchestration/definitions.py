"""Daily incremental pipeline and manually triggered backfills."""

import json
from datetime import date

from dagster import (
    AssetCheckResult,
    AssetCheckSeverity,
    AssetExecutionContext,
    DailyPartitionsDefinition,
    Definitions,
    ScheduleDefinition,
    asset,
    asset_check,
    define_asset_job,
)

from copower.analysis.enso import refresh_oni
from copower.gold import build_gold
from copower.ingest.xm import load_metrics
from copower.lakehouse import build_silver
from copower.quality.checks import write_quality_report


@asset(description="Fetch what is new in XM, plus the recent days it may still correct.")
def xm_bronze(context: AssetExecutionContext) -> dict[str, int]:
    """Load from the last stored day, however long ago the previous run was."""
    counts = load_metrics(incremental=True)
    context.add_output_metadata({"metric_counts": json.dumps(counts)})
    return counts


@asset(
    partitions_def=DailyPartitionsDefinition(start_date="2015-01-01"),
    description="Backfill one selected Colombia calendar day from the XM API.",
)
def xm_backfill_day(context: AssetExecutionContext) -> dict[str, int]:
    """Partitioned historical load, useful for selecting a backfill date range in Dagster."""
    partition_date = date.fromisoformat(context.partition_key)
    return load_metrics(start=partition_date, end=partition_date)


@asset(deps=[xm_bronze], description="Merge new and changed bronze windows into Delta silver.")
def silver_market_events(context: AssetExecutionContext) -> dict[str, int]:
    """Bring silver up to date and refresh the Parquet snapshot."""
    result = build_silver()
    context.add_output_metadata(dict(result))
    return result


@asset(description="Download NOAA's Oceanic Niño Index.")
def noaa_oni() -> int:
    """Refresh the ONI series the monthly mart joins."""
    return refresh_oni()


@asset(deps=[silver_market_events, noaa_oni], description="Build and test the dbt marts.")
def gold_marts() -> None:
    """Run dbt; a failing model or data test fails the asset."""
    build_gold()


daily_job = define_asset_job(
    "daily_market_incremental",
    selection=[xm_bronze, silver_market_events, noaa_oni, gold_marts],
)
daily_schedule = ScheduleDefinition(
    job=daily_job, cron_schedule="0 7 * * *", execution_timezone="America/Bogota"
)


@asset_check(asset=silver_market_events, blocking=True)
def silver_data_quality() -> AssetCheckResult:
    """Stop before gold when silver is wrong; only warn when XM is late or still correcting."""
    report = write_quality_report()
    metadata = {
        key: value if isinstance(value, str) else json.dumps(value, default=str)
        for key, value in report.items()
        if key != "passed"
    }
    if report["errors"]:
        return AssetCheckResult(passed=False, metadata=metadata)
    return AssetCheckResult(
        passed=not report["warnings"], severity=AssetCheckSeverity.WARN, metadata=metadata
    )


defs = Definitions(
    assets=[xm_bronze, xm_backfill_day, silver_market_events, noaa_oni, gold_marts],
    asset_checks=[silver_data_quality],
    jobs=[daily_job],
    schedules=[daily_schedule],
)
