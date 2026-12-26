"""XM API catalog, bounded date-window extraction, and raw response landing."""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Iterator
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from time import monotonic
from typing import Any, cast
from uuid import uuid4

import httpx

from copower.settings import settings

LOGGER = logging.getLogger(__name__)
# Metric -> the entity level this project uses; the catalog offers several for some metrics.
METRIC_ENTITIES = {
    "PrecBolsNaci": "Sistema",
    "DemaCome": "Sistema",
    "Gene": "Recurso",
    "VoluUtilDiarEner": "Embalse",
    "PorcVoluUtilDiar": "Sistema",
    "AporEner": "Rio",
    "AporEnerMediHist": "Rio",
}
DEFAULT_METRIC_IDS = list(METRIC_ENTITIES)


@dataclass(frozen=True)
class Metric:
    """A metric row returned by XM's live ListadoMetricas catalog."""

    metric_id: str
    metric_name: str
    entity: str
    max_days: int
    metric_type: str
    units: str
    description: str

    @property
    def endpoint(self) -> str:
        """Return the endpoint family XM publishes for this metric."""
        return "hourly" if self.metric_type == "HourlyEntities" else "daily"


class XMClient:
    """Small synchronous client honoring catalog request limits and retrying failures."""

    def __init__(
        self,
        base_url: str = settings.xm_base_url,
        max_retries: int = settings.xm_max_retries,
        delay_seconds: float = settings.xm_request_delay_seconds,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.max_retries = max_retries
        self.delay_seconds = delay_seconds
        self.client = httpx.Client(timeout=60, transport=transport)

    def post(self, endpoint: str, body: dict[str, Any]) -> dict[str, Any]:
        """POST JSON to XM, retrying network, rate-limit and server errors with backoff."""
        for attempt in range(self.max_retries + 1):
            try:
                response = self.client.post(f"{self.base_url}/{endpoint}", json=body)
                response.raise_for_status()
                return cast(dict[str, Any], response.json())
            except (httpx.HTTPError, ValueError) as exc:
                # A malformed request stays malformed: only 408/429 are worth repeating.
                rejected = (
                    isinstance(exc, httpx.HTTPStatusError)
                    and exc.response.status_code < 500
                    and exc.response.status_code not in {408, 429}
                )
                if rejected or attempt >= self.max_retries:
                    raise
                time.sleep(min(30.0, 0.5 * (2**attempt)))
        raise RuntimeError("unreachable retry state")

    def catalog(self) -> list[Metric]:
        """Fetch and parse the live XM metric catalog; no metric IDs are hard-coded here."""
        payload = self.post("Lists", {"MetricId": "ListadoMetricas"})
        metrics = []
        for item in payload.get("Items", []):
            for entity_row in item.get("ListEntities", []):
                values = entity_row.get("Values", {})
                metrics.append(
                    Metric(
                        metric_id=values["MetricId"],
                        metric_name=values["MetricName"],
                        entity=values["Entity"],
                        max_days=int(values["MaxDays"]),
                        metric_type=values["Type"],
                        units=values.get("MetricUnits", ""),
                        description=values.get("MetricDescription", ""),
                    )
                )
        if not metrics:
            raise ValueError("XM returned an empty metric catalog")
        return metrics

    def fetch(self, metric: Metric, start: date, end: date) -> dict[str, Any]:
        """Fetch one inclusive date window, capped to the metric catalog's MaxDays."""
        if end < start or (end - start).days + 1 > metric.max_days:
            raise ValueError(f"window must be 1..{metric.max_days} inclusive days")
        body = {
            "MetricId": metric.metric_id,
            "Entity": metric.entity,
            "StartDate": start.isoformat(),
            "EndDate": end.isoformat(),
            "Filter": [],
        }
        if self.delay_seconds:
            time.sleep(self.delay_seconds)
        return self.post(metric.endpoint, body)

    def close(self) -> None:
        """Close the underlying HTTP connection pool."""
        self.client.close()


def date_windows(start: date, end: date, max_days: int) -> list[tuple[date, date]]:
    """Split an inclusive date range into windows no larger than `max_days`."""
    if max_days < 1 or end < start:
        raise ValueError("expected a positive max_days and end >= start")
    windows = []
    cursor = start
    while cursor <= end:
        window_end = min(end, cursor + timedelta(days=max_days - 1))
        windows.append((cursor, window_end))
        cursor = window_end + timedelta(days=1)
    return windows


def incremental_start(watermark: date | None, end: date, revision_days: int) -> date:
    """Return the first day an incremental load must request.

    It goes back `revision_days` from the last day already loaded, not from today: after a week
    of missed runs the request still starts where the data stopped, so no gap is left behind.
    """
    last_loaded = min(watermark, end) if watermark else end
    return last_loaded - timedelta(days=revision_days - 1)


def next_watermark(watermark: date | None, start: date, latest_observed: date) -> date:
    """Advance the watermark only when the loaded range touches what was already loaded.

    An old or isolated backfill must not move it: going back would repeat work, and jumping
    ahead would hide the days in between from every later incremental load.
    """
    if watermark is None:
        return latest_observed
    if start > watermark + timedelta(days=1):
        return watermark
    return max(watermark, latest_observed)


def load_metrics(
    metric_ids: list[str] | None = None,
    start: date | None = None,
    end: date | None = None,
    client: XMClient | None = None,
    incremental: bool = False,
) -> dict[str, int]:
    """Download catalog-selected XM metric windows as request-annotated bronze JSON."""
    owns_client = client is None
    xm = client or XMClient()
    run_id = str(uuid4())
    end = end or date.today()
    counts: dict[str, int] = {}
    watermark_path = settings.data_dir / "lakehouse" / "watermarks.json"
    watermarks: dict[str, str] = (
        json.loads(watermark_path.read_text(encoding="utf-8")) if watermark_path.exists() else {}
    )
    try:
        requested_ids = metric_ids or DEFAULT_METRIC_IDS
        selected = [
            metric
            for metric in xm.catalog()
            if metric.metric_type != "ListsEntities"
            and metric.entity == METRIC_ENTITIES.get(metric.metric_id, metric.entity)
            and metric.metric_id in requested_ids
        ]
        missing = set(requested_ids) - {m.metric_id for m in selected}
        if missing:
            raise ValueError(f"XM catalog does not contain: {', '.join(sorted(missing))}")
        for metric in selected:
            known = watermarks.get(metric.metric_id)
            watermark = date.fromisoformat(known) if known else None
            if incremental and start is None:
                metric_start = incremental_start(watermark, end, settings.xm_revision_days)
            else:
                metric_start = start or date.fromisoformat(settings.xm_start_date)
            if metric_start > end:
                counts[metric.metric_id] = 0
                continue
            rows, latest_observed = _load_metric(xm, metric, metric_start, end, run_id)
            counts[metric.metric_id] = rows
            if latest_observed is not None:
                advanced = next_watermark(watermark, metric_start, latest_observed)
                watermarks[metric.metric_id] = advanced.isoformat()
                watermark_path.parent.mkdir(parents=True, exist_ok=True)
                watermark_path.write_text(json.dumps(watermarks, indent=2), encoding="utf-8")
        if any(m.metric_id == "Gene" for m in selected):
            _land_bronze(
                "dimensions/resources.json",
                {
                    "retrieved_at": datetime.now(UTC).isoformat(),
                    "metric_id": "ListadoRecursos",
                    "response": xm.post(
                        "Lists", {"MetricId": "ListadoRecursos", "Entity": "Sistema"}
                    ),
                },
            )
    finally:
        if owns_client:
            xm.close()
    return counts


def _load_metric(
    xm: XMClient, metric: Metric, start: date, end: date, run_id: str
) -> tuple[int, date | None]:
    """Land every window of one metric; return its row count and the last day with data."""
    entity_key = "HourlyEntities" if metric.metric_type == "HourlyEntities" else "DailyEntities"
    rows = 0
    latest_observed: date | None = None
    started = monotonic()
    for window_start, window_end in date_windows(start, end, metric.max_days):
        window_started = monotonic()
        try:
            payload = xm.fetch(metric, window_start, window_end)
        except Exception as exc:
            _audit(run_id, metric, window_start, window_end, rows, started, error=str(exc))
            raise
        items = payload.get("Items", [])
        rows += sum(len(item.get(entity_key, [])) for item in items)
        observed = [date.fromisoformat(item["Date"]) for item in items if item.get("Date")]
        if observed:
            latest_observed = max([*observed, latest_observed or observed[0]])
        # The end date is part of the name: a one-day reload of 1 March must not overwrite
        # the monthly window that also starts on 1 March.
        _land_bronze(
            f"{metric.metric_id}/{window_start}_{window_end}.json",
            {
                "run_id": run_id,
                "metric": asdict(metric),
                "request": {"start": window_start.isoformat(), "end": window_end.isoformat()},
                "retrieved_at": datetime.now(UTC).isoformat(),
                "response": payload,
                "duration_seconds": round(monotonic() - window_started, 3),
            },
        )
        LOGGER.info(
            "XM window landed",
            extra={
                "metric": metric.metric_id,
                "start": str(window_start),
                "end": str(window_end),
                "items": len(items),
            },
        )
    _audit(run_id, metric, start, end, rows, started)
    return rows, latest_observed


def _audit(
    run_id: str,
    metric: Metric,
    start: date,
    end: date,
    rows: int,
    started: float,
    error: str | None = None,
) -> None:
    """Append one line to the load audit."""
    entry: dict[str, Any] = {
        "run_id": run_id,
        "metric": metric.metric_id,
        "start": start.isoformat(),
        "end": end.isoformat(),
        "rows": rows,
        "status": "success" if error is None else "failure",
        "duration_seconds": round(monotonic() - started, 3),
    }
    if error is not None:
        entry["error"] = error
    path = settings.data_dir / "load_audit.jsonl"
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as audit:
        audit.write(json.dumps(entry) + "\n")


def _land_bronze(relative_path: str, record: dict[str, Any]) -> None:
    """Write one raw record to local bronze and, when configured, to MinIO."""
    path = settings.data_dir / "lakehouse" / "bronze" / relative_path
    path.parent.mkdir(parents=True, exist_ok=True)
    body = json.dumps(record, ensure_ascii=False).encode("utf-8")
    path.write_bytes(body)
    if settings.minio_bronze_upload and settings.minio_endpoint:
        import boto3

        boto3.client(
            "s3",
            endpoint_url=settings.minio_endpoint,
            aws_access_key_id=settings.minio_access_key,
            aws_secret_access_key=settings.minio_secret_key,
            region_name="us-east-1",
        ).put_object(
            Bucket=settings.minio_bucket,
            Key=f"bronze/{relative_path}",
            Body=body,
            ContentType="application/json",
        )


def bronze_files(data_dir: Path, metric_ids: list[str] | None = None) -> list[Path]:
    """List landed windows in stable path order, leaving out dimension snapshots."""
    root = data_dir / "lakehouse" / "bronze"
    return sorted(
        path
        for path in root.glob("*/*.json")
        if path.parent.name != "dimensions"
        and (metric_ids is None or path.parent.name in metric_ids)
    )


def read_bronze_file(path: Path) -> dict[str, Any]:
    """Read one landed window."""
    return cast(dict[str, Any], json.loads(path.read_text(encoding="utf-8")))


def iter_bronze_records(
    data_dir: Path, metric_ids: list[str] | None = None
) -> Iterator[dict[str, Any]]:
    """Read landed bronze windows in stable path order."""
    for path in bronze_files(data_dir, metric_ids):
        yield read_bronze_file(path)
