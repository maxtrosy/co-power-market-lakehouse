"""Delta Lake silver upserts and dbt-friendly Parquet snapshots."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.exceptions import ClientError
from deltalake import DeltaTable, write_deltalake
from filelock import FileLock

from copower.ingest.xm import Metric, iter_bronze_records
from copower.settings import settings
from copower.transform import deduplicate_events, enrich_resource_metadata, normalize_response


def build_silver(data_dir: Path | None = None) -> int:
    """Normalize and merge one bronze request window at a time, then export a Parquet snapshot."""
    root = data_dir or settings.data_dir
    dimension_file = root / "lakehouse" / "bronze" / "dimensions" / "resources.json"
    for record in iter_bronze_records(root):
        meta = record["metric"]
        metric = Metric(**meta)
        events = normalize_response(metric, record["response"])
        enrich_resource_metadata(events, dimension_file)
        if events:
            upsert_silver_events(events, root, export_snapshot=False)
    return export_silver_snapshot(root)


def upsert_silver_events(
    events: list[dict[str, Any]], data_dir: Path | None = None, export_snapshot: bool = True
) -> None:
    """Idempotently merge normalized events to Delta and refresh the local Parquet export."""
    root = data_dir or settings.data_dir
    events = deduplicate_events(events)
    if not events:
        return
    lock_path = root / "lakehouse" / ".delta-write.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with FileLock(str(lock_path), timeout=300):
        _write_delta_table(events)
        if export_snapshot:
            _export_silver_snapshot(root)


def _write_delta_table(events: list[dict[str, Any]]) -> None:
    """Write the Delta table while holding the shared single-writer lock."""
    if settings.lakehouse_uri.startswith("s3://"):
        table_uri = f"{settings.lakehouse_uri.rstrip('/')}/silver/market_events"
        storage_options = {
            "AWS_ACCESS_KEY_ID": settings.minio_access_key,
            "AWS_SECRET_ACCESS_KEY": settings.minio_secret_key,
            "AWS_ENDPOINT_URL": settings.minio_endpoint or "",
            "AWS_REGION": "us-east-1",
            "allow_http": "true",
            "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
            "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false",
        }
        exists = _s3_delta_table_exists(table_uri)
    else:
        table_uri = str(Path(settings.lakehouse_uri) / "silver" / "market_events")
        storage_options = None
        Path(table_uri).parent.mkdir(parents=True, exist_ok=True)
        exists = (Path(table_uri) / "_delta_log").exists()
    table = pa.Table.from_pylist(events)
    if exists:
        delta = DeltaTable(table_uri, storage_options=storage_options)
        (
            delta.merge(
                table,
                "source.metric = target.metric AND source.date = target.date "
                "AND source.timestamp = target.timestamp "
                "AND source.entity_id = target.entity_id",
                source_alias="source",
                target_alias="target",
            )
            .when_matched_update_all()
            .when_not_matched_insert_all()
            .execute()
        )
    else:
        write_deltalake(
            table_uri,
            table,
            mode="error",
            partition_by=["metric", "date"],
            storage_options=storage_options,
        )


def export_silver_snapshot(data_dir: Path | None = None) -> int:
    """Refresh the local Parquet snapshot from the current Delta version and return its row count."""
    root = data_dir or settings.data_dir
    lock_path = root / "lakehouse" / ".delta-write.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with FileLock(str(lock_path), timeout=300):
        return _export_silver_snapshot(root)


def _export_silver_snapshot(root: Path) -> int:
    """Materialize a local Parquet snapshot while holding the Delta write lock."""
    if settings.lakehouse_uri.startswith("s3://"):
        table_uri = f"{settings.lakehouse_uri.rstrip('/')}/silver/market_events"
        storage_options = {
            "AWS_ACCESS_KEY_ID": settings.minio_access_key,
            "AWS_SECRET_ACCESS_KEY": settings.minio_secret_key,
            "AWS_ENDPOINT_URL": settings.minio_endpoint or "",
            "AWS_REGION": "us-east-1",
            "allow_http": "true",
            "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
            "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false",
        }
    else:
        table_uri = str(Path(settings.lakehouse_uri) / "silver" / "market_events")
        storage_options = None
    exists = (
        _s3_delta_table_exists(table_uri)
        if settings.lakehouse_uri.startswith("s3://")
        else (Path(table_uri) / "_delta_log").exists()
    )
    if not exists:
        return 0
    snapshot = DeltaTable(table_uri, storage_options=storage_options).to_pyarrow_table()
    parquet_path = root / "lakehouse" / "silver_parquet"
    parquet_path.mkdir(parents=True, exist_ok=True)
    pq.write_table(snapshot, parquet_path / "market_events.parquet", compression="zstd")
    (parquet_path / "_metadata.json").write_text(
        json.dumps(
            {
                "format": "parquet export",
                "source_table_format": "Delta Lake",
                "natural_key": ["metric", "timestamp", "entity_id"],
                "rows": snapshot.num_rows,
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    return int(snapshot.num_rows)


def _s3_delta_table_exists(table_uri: str) -> bool:
    """Check the first transaction log object without treating network/auth failures as absence."""
    parsed = urlparse(table_uri)
    try:
        boto3.client(
            "s3",
            endpoint_url=settings.minio_endpoint,
            aws_access_key_id=settings.minio_access_key,
            aws_secret_access_key=settings.minio_secret_key,
            region_name="us-east-1",
        ).head_object(
            Bucket=parsed.netloc,
            Key=f"{parsed.path.lstrip('/')}/_delta_log/00000000000000000000.json",
        )
        return True
    except ClientError as exc:
        error_code = str(exc.response.get("Error", {}).get("Code", ""))
        if error_code in {"404", "NoSuchKey", "NotFound"}:
            return False
        raise
