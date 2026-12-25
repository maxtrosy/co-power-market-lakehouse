"""Delta Lake silver table: full rebuilds, incremental merges and the Parquet snapshot for dbt.

The table is partitioned by `metric` and `year`, not by day. A day of one hourly metric is 24
rows, so daily partitions turn the table into tens of thousands of tiny files that every merge
has to open.
"""

from __future__ import annotations

import json
import logging
import os
from collections.abc import Callable, Iterator
from datetime import date
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import boto3
import duckdb
import pyarrow as pa
import pyarrow.compute as pc
from botocore.exceptions import ClientError
from deltalake import DeltaTable, write_deltalake
from filelock import FileLock

from copower.ingest.xm import Metric, bronze_files, read_bronze_file
from copower.settings import settings
from copower.transform import enrich_resource_metadata, normalize_response

LOGGER = logging.getLogger(__name__)

# The first layout lived in `market_events`, partitioned by day. Delta cannot change the
# partitioning of an existing table, so the yearly layout has its own path.
SILVER_TABLE = "market_events_v2"
PARTITION_COLUMNS = ["metric", "year"]
SILVER_SCHEMA = pa.schema(
    [
        pa.field("metric", pa.string(), nullable=False),
        pa.field("year", pa.int32(), nullable=False),
        pa.field("timestamp", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("date", pa.date32(), nullable=False),
        pa.field("hour", pa.int32(), nullable=False),
        pa.field("entity_type", pa.string()),
        pa.field("entity_id", pa.string(), nullable=False),
        pa.field("entity_name", pa.string()),
        pa.field("value", pa.float64(), nullable=False),
        pa.field("unit", pa.string(), nullable=False),
        pa.field("is_holiday", pa.bool_()),
        pa.field("technology", pa.string()),
        pa.field("resource_type", pa.string()),
        pa.field("energy_source", pa.string()),
        pa.field("region", pa.string()),
        pa.field("retrieved_at", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)
# Events with no known download time must never replace a row that has one.
UNKNOWN_RETRIEVAL = "1970-01-01T00:00:00+00:00"


def events_to_table(events: list[dict[str, Any]]) -> pa.Table:
    """Convert normalized event rows to the typed silver schema, ignoring unknown fields."""
    columns = []
    for field in SILVER_SCHEMA:
        if field.name == "year":
            raw: list[Any] = [int(str(event["date"])[:4]) for event in events]
        elif field.name == "retrieved_at":
            raw = [event.get("retrieved_at") or UNKNOWN_RETRIEVAL for event in events]
        else:
            raw = [event.get(field.name) for event in events]
        if pa.types.is_timestamp(field.type) or pa.types.is_date(field.type):
            columns.append(pc.cast(pa.array(raw, pa.string()), field.type))
        else:
            columns.append(pa.array(raw, field.type))
    return pa.Table.from_arrays(columns, schema=SILVER_SCHEMA)


def keep_latest(table: pa.Table) -> pa.Table:
    """Keep one row per (metric, timestamp, entity_id): the one downloaded last."""
    if table.num_rows < 2:
        return table
    keys = ["metric", "timestamp", "entity_id"]
    ordered = table.sort_by([(key, "ascending") for key in [*keys, "retrieved_at"]])
    same_as_next = pa.array([True] * (ordered.num_rows - 1))
    for key in keys:
        column = ordered[key].combine_chunks()
        same_as_next = pc.and_(same_as_next, pc.equal(column[:-1], column[1:]))
    keep = pa.concat_arrays([pc.invert(same_as_next), pa.array([True])])
    return ordered.filter(keep)


def _split_by_partition(table: pa.Table) -> Iterator[pa.Table]:
    """Yield deduplicated rows grouped by table partition."""
    pairs = (
        table.group_by(PARTITION_COLUMNS)
        .aggregate([])
        .sort_by([(column, "ascending") for column in PARTITION_COLUMNS])
    )
    for pair in pairs.to_pylist():
        mask = pc.and_(
            pc.equal(table["metric"], pair["metric"]), pc.equal(table["year"], pair["year"])
        )
        yield keep_latest(table.filter(mask))


def _iter_partitions(files: list[Path], dimension_file: Path) -> Iterator[pa.Table]:
    """Normalize bronze windows and yield each (metric, year) once its last window was read.

    Files are read per metric in window order, so a year is complete as soon as the next window
    starts in a later one. That keeps memory bounded by a year of one metric.
    """
    by_metric: dict[str, list[Path]] = {}
    for path in files:
        by_metric.setdefault(path.parent.name, []).append(path)
    for metric_id in sorted(by_metric):
        buffered: list[pa.Table] = []
        for path in sorted(by_metric[metric_id], key=lambda item: item.name):
            window_year = int(path.name[:4])
            if buffered and window_year > min(pc.min(t["year"]).as_py() for t in buffered):
                pending = pa.concat_tables(buffered)
                complete = pc.less(pending["year"], window_year)
                yield from _split_by_partition(pending.filter(complete))
                rest = pending.filter(pc.invert(complete))
                buffered = [rest] if rest.num_rows else []
            record = read_bronze_file(path)
            metric = Metric(**record["metric"])
            events = normalize_response(metric, record["response"], record.get("retrieved_at"))
            enrich_resource_metadata(events, dimension_file)
            if events:
                buffered.append(events_to_table(events))
        if buffered:
            yield from _split_by_partition(pa.concat_tables(buffered))


def table_location() -> tuple[str, dict[str, str] | None]:
    """Return the silver table URI and the storage options it needs."""
    if settings.lakehouse_uri.startswith("s3://"):
        return (
            f"{settings.lakehouse_uri.rstrip('/')}/silver/{SILVER_TABLE}",
            {
                "AWS_ACCESS_KEY_ID": settings.minio_access_key,
                "AWS_SECRET_ACCESS_KEY": settings.minio_secret_key,
                "AWS_ENDPOINT_URL": settings.minio_endpoint or "",
                "AWS_REGION": "us-east-1",
                "allow_http": "true",
                "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
                "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false",
            },
        )
    return str(Path(settings.lakehouse_uri) / "silver" / SILVER_TABLE), None


def open_silver() -> DeltaTable | None:
    """Open the silver table, or return None when it has not been created yet."""
    uri, storage_options = table_location()
    exists = (
        _s3_delta_table_exists(uri)
        if storage_options is not None
        else (Path(uri) / "_delta_log").exists()
    )
    return DeltaTable(uri, storage_options=storage_options) if exists else None


def _writer_lock(root: Path) -> FileLock:
    """Return the lock shared by every local process that writes the table."""
    path = root / "lakehouse" / ".delta-write.lock"
    path.parent.mkdir(parents=True, exist_ok=True)
    return FileLock(str(path), timeout=300)


def _replace_table(partitions: Iterator[pa.Table]) -> None:
    """Write every partition in one commit, replacing whatever the table held."""
    uri, storage_options = table_location()
    if storage_options is None:
        Path(uri).parent.mkdir(parents=True, exist_ok=True)
    reader = pa.RecordBatchReader.from_batches(
        SILVER_SCHEMA, (batch for table in partitions for batch in table.to_batches())
    )
    write_deltalake(
        uri,
        reader,
        mode="overwrite",
        partition_by=PARTITION_COLUMNS,
        storage_options=storage_options,
    )


def _merge_partition(delta: DeltaTable, rows: pa.Table) -> dict[str, Any]:
    """Merge rows of one (metric, year) partition, letting only newer downloads replace values."""
    metric = str(rows["metric"][0].as_py()).replace("'", "''")
    year = int(rows["year"][0].as_py())
    return dict(
        delta.merge(
            rows,
            # The literals let Delta skip every file outside this partition.
            f"target.metric = '{metric}' AND target.year = {year} "
            "AND source.metric = target.metric AND source.year = target.year "
            "AND source.timestamp = target.timestamp AND source.entity_id = target.entity_id",
            source_alias="source",
            target_alias="target",
        )
        .when_matched_update_all(predicate="source.retrieved_at > target.retrieved_at")
        .when_not_matched_insert_all()
        .execute()
    )


def _state_path(root: Path) -> Path:
    return root / "lakehouse" / "silver" / "_processed_windows.json"


def _fingerprints(files: list[Path], root: Path) -> dict[str, str]:
    """Identify each bronze file by size and modification time, without reading it."""
    result = {}
    for path in files:
        info = path.stat()
        result[path.relative_to(root).as_posix()] = f"{info.st_size}-{info.st_mtime_ns}"
    return result


def _load_state(root: Path, table_id: str) -> dict[str, str]:
    """Return the windows already merged into this table; empty if the state is for another one."""
    path = _state_path(root)
    if not path.exists():
        return {}
    state = json.loads(path.read_text(encoding="utf-8"))
    return dict(state["files"]) if state.get("table_id") == table_id else {}


def _save_state(root: Path, table_id: str, files: dict[str, str]) -> None:
    _write_atomically(
        _state_path(root),
        lambda path: path.write_text(
            json.dumps({"table_id": table_id, "files": files}, indent=1), encoding="utf-8"
        ),
    )


def _write_atomically(target: Path, write: Callable[[Path], object]) -> None:
    """Write next to the target and rename, so readers never see a half-written file."""
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = target.with_name(f"{target.name}.tmp")
    write(temporary)
    os.replace(temporary, target)


def build_silver(data_dir: Path | None = None, full: bool = False) -> dict[str, int]:
    """Bring silver up to date with bronze and refresh the Parquet snapshot.

    Only windows that are new or changed since the last run are merged. The state file is
    written after the merges: a crash in between repeats work but cannot lose or duplicate rows.
    A full run rebuilds the table from bronze in a single commit.
    """
    root = data_dir or settings.data_dir
    dimension_file = root / "lakehouse" / "bronze" / "dimensions" / "resources.json"
    files = bronze_files(root)
    fingerprints = _fingerprints(files, root)
    with _writer_lock(root):
        delta = open_silver()
        merged = 0
        if full or delta is None:
            if not files:
                return {"windows": 0, "partitions": 0, "silver_rows": 0}
            pending = files
            _replace_table(_iter_partitions(files, dimension_file))
            delta = open_silver()
            assert delta is not None
            merged = len({(f["metric"], f["year"]) for f in delta.partitions()})
        else:
            done = _load_state(root, str(delta.metadata().id))
            pending = [
                path
                for path in files
                if done.get(key := path.relative_to(root).as_posix()) != fingerprints[key]
            ]
            for rows in _iter_partitions(pending, dimension_file):
                metrics = _merge_partition(delta, rows)
                merged += 1
                LOGGER.info(
                    "Silver partition merged",
                    extra={
                        "metric": rows["metric"][0].as_py(),
                        "year": rows["year"][0].as_py(),
                        "inserted": metrics.get("num_target_rows_inserted"),
                        "updated": metrics.get("num_target_rows_updated"),
                    },
                )
        if pending:
            _maintain(delta)
        _save_state(root, str(delta.metadata().id), fingerprints)
        rows_total = _export_silver_snapshot(root, delta)
    return {"windows": len(pending), "partitions": merged, "silver_rows": rows_total}


def _maintain(delta: DeltaTable) -> None:
    """Compact small files and drop the ones no recent table version uses."""
    delta.optimize.compact()
    delta.vacuum(retention_hours=settings.silver_vacuum_hours, dry_run=False)


def upsert_silver_events(
    events: list[dict[str, Any]], data_dir: Path | None = None, export_snapshot: bool = True
) -> None:
    """Idempotently merge normalized events, creating the table if needed."""
    root = data_dir or settings.data_dir
    if not events:
        return
    with _writer_lock(root):
        partitions = _split_by_partition(events_to_table(events))
        delta = open_silver()
        if delta is None:
            _replace_table(partitions)
            delta = open_silver()
            assert delta is not None
        else:
            for rows in partitions:
                _merge_partition(delta, rows)
        if export_snapshot:
            _export_silver_snapshot(root, delta)


def snapshot_path(data_dir: Path | None = None) -> Path:
    """Return the Parquet file dbt and the quality checks read."""
    root = data_dir or settings.data_dir
    return root / "lakehouse" / "silver_parquet" / "market_events.parquet"


def export_silver_snapshot(data_dir: Path | None = None) -> int:
    """Refresh the local Parquet snapshot from the current Delta version and return its row count."""
    root = data_dir or settings.data_dir
    with _writer_lock(root):
        delta = open_silver()
        return _export_silver_snapshot(root, delta) if delta is not None else 0


def _export_silver_snapshot(root: Path, delta: DeltaTable) -> int:
    """Stream the table to one sorted Parquet file while holding the Delta write lock."""
    connection = duckdb.connect()
    try:
        connection.register("silver", delta.to_pyarrow_dataset())

        def copy(path: Path) -> None:
            target = str(path).replace("'", "''")
            connection.execute(
                "copy (select * from silver order by metric, timestamp, entity_id) "
                f"to '{target}' (format parquet, compression zstd)"
            )

        _write_atomically(snapshot_path(root), copy)
        found = connection.execute("select count(*) from silver").fetchone()
        rows = int(found[0]) if found else 0
    finally:
        connection.close()
    _write_atomically(
        snapshot_path(root).with_name("_metadata.json"),
        lambda path: path.write_text(
            json.dumps(
                {
                    "format": "parquet export",
                    "source_table_format": "Delta Lake",
                    "source_table": SILVER_TABLE,
                    "source_version": delta.version(),
                    "natural_key": ["metric", "timestamp", "entity_id"],
                    "exported_on": date.today().isoformat(),
                    "rows": rows,
                },
                indent=2,
            ),
            encoding="utf-8",
        ),
    )
    return rows


def _s3_delta_table_exists(table_uri: str) -> bool:
    """Look for a transaction log without treating network/auth failures as absence."""
    parsed = urlparse(table_uri)
    try:
        found = boto3.client(
            "s3",
            endpoint_url=settings.minio_endpoint,
            aws_access_key_id=settings.minio_access_key,
            aws_secret_access_key=settings.minio_secret_key,
            region_name="us-east-1",
        ).list_objects_v2(
            Bucket=parsed.netloc, Prefix=f"{parsed.path.lstrip('/')}/_delta_log/", MaxKeys=1
        )
        return int(found.get("KeyCount", 0)) > 0
    except ClientError as exc:
        error_code = str(exc.response.get("Error", {}).get("Code", ""))
        if error_code in {"404", "NoSuchKey", "NotFound"}:
            return False
        raise
