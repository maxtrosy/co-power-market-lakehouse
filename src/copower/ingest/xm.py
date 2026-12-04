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
DEFAULT_METRIC_IDS = [
    "PrecBolsNaci",
    "DemaCome",
    "Gene",
    "VoluUtilDiarEner",
    "PorcVoluUtilDiar",
    "AporEner",
    "AporEnerMediHist",
]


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
        """POST JSON to XM, retrying transient and rate-limited responses with backoff."""
        for attempt in range(self.max_retries + 1):
            try:
                response = self.client.post(f"{self.base_url}/{endpoint}", json=body)
                if response.status_code == 429 or response.status_code >= 500:
                    response.raise_for_status()
                response.raise_for_status()
                return cast(dict[str, Any], response.json())
            except (httpx.HTTPError, ValueError):
                if attempt >= self.max_retries:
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
    base_start = start or date.fromisoformat(settings.xm_start_date)
    if incremental and start is None:
        base_start = max(base_start, end - timedelta(days=2))
    counts: dict[str, int] = {}
    audit_path = settings.data_dir / "load_audit.jsonl"
    watermark_path = settings.data_dir / "lakehouse" / "watermarks.json"
    watermarks = (
        json.loads(watermark_path.read_text(encoding="utf-8")) if watermark_path.exists() else {}
    )
    try:
        catalog = xm.catalog()
        preferred = {
            "PrecBolsNaci": "Sistema",
            "DemaCome": "Sistema",
            "Gene": "Recurso",
            "VoluUtilDiarEner": "Embalse",
            "AporEner": "Rio",
            "AporEnerMediHist": "Rio",
            "PorcVoluUtilDiar": "Sistema",
        }
        requested_ids = metric_ids or DEFAULT_METRIC_IDS
        selected = [
            m
            for m in catalog
            if m.metric_type != "ListsEntities"
            and m.entity == preferred.get(m.metric_id, m.entity)
            and m.metric_id in requested_ids
        ]
        missing = set(requested_ids) - {m.metric_id for m in selected}
        if missing:
            raise ValueError(f"XM catalog does not contain: {', '.join(sorted(missing))}")
        for metric in selected:
            metric_start = base_start
            if incremental and metric.metric_id in watermarks:
                # Re-read two days so late/corrected source records replace older values.
                metric_start = max(
                    base_start, date.fromisoformat(watermarks[metric.metric_id]) - timedelta(days=2)
                )
            if metric_start > end:
                counts[metric.metric_id] = 0
                continue
            rows = 0
            metric_started = monotonic()
            latest_observed: date | None = None
            for window_start, window_end in date_windows(metric_start, end, metric.max_days):
                window_started = monotonic()
                try:
                    payload = xm.fetch(metric, window_start, window_end)
                except Exception as exc:
                    audit_path.parent.mkdir(parents=True, exist_ok=True)
                    with audit_path.open("a", encoding="utf-8") as audit:
                        audit.write(
                            json.dumps(
                                {
                                    "run_id": run_id,
                                    "metric": metric.metric_id,
                                    "start": window_start.isoformat(),
                                    "end": window_end.isoformat(),
                                    "rows": rows,
                                    "status": "failure",
                                    "error": str(exc),
                                    "duration_seconds": round(monotonic() - metric_started, 3),
                                }
                            )
                            + "\n"
                        )
                    raise
                items = payload.get("Items", [])
                entity_key = (
                    "HourlyEntities" if metric.metric_type == "HourlyEntities" else "DailyEntities"
                )
                rows += sum(len(item.get(entity_key, [])) for item in items)
                observed_dates = [
                    date.fromisoformat(item["Date"]) for item in items if item.get("Date")
                ]
                if observed_dates:
                    latest_observed = max(
                        max(observed_dates), latest_observed or min(observed_dates)
                    )
                record = {
                    "run_id": run_id,
                    "metric": asdict(metric),
                    "request": {"start": window_start.isoformat(), "end": window_end.isoformat()},
                    "retrieved_at": datetime.now(UTC).isoformat(),
                    "response": payload,
                    "duration_seconds": round(monotonic() - window_started, 3),
                }
                path = (
                    settings.data_dir
                    / "lakehouse"
                    / "bronze"
                    / metric.metric_id
                    / f"{window_start}.json"
                )
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(json.dumps(record, ensure_ascii=False), encoding="utf-8")
                if settings.minio_bronze_upload and settings.minio_endpoint:
                    import boto3

                    s3 = boto3.client(
                        "s3",
                        endpoint_url=settings.minio_endpoint,
                        aws_access_key_id=settings.minio_access_key,
                        aws_secret_access_key=settings.minio_secret_key,
                        region_name="us-east-1",
                    )
                    key = f"bronze/{metric.metric_id}/{window_start}.json"
                    s3.put_object(
                        Bucket=settings.minio_bucket,
                        Key=key,
                        Body=path.read_bytes(),
                        ContentType="application/json",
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
            counts[metric.metric_id] = rows
            if latest_observed is not None:
                watermarks[metric.metric_id] = latest_observed.isoformat()
                watermark_path.parent.mkdir(parents=True, exist_ok=True)
                watermark_path.write_text(json.dumps(watermarks, indent=2), encoding="utf-8")
            audit_path.parent.mkdir(parents=True, exist_ok=True)
            with audit_path.open("a", encoding="utf-8") as audit:
                audit.write(
                    json.dumps(
                        {
                            "run_id": run_id,
                            "metric": metric.metric_id,
                            "start": metric_start.isoformat(),
                            "end": end.isoformat(),
                            "rows": rows,
                            "status": "success",
                            "duration_seconds": round(monotonic() - metric_started, 3),
                        }
                    )
                    + "\n"
                )
        if any(m.metric_id == "Gene" for m in selected):
            dimension = xm.post("Lists", {"MetricId": "ListadoRecursos", "Entity": "Sistema"})
            dimension_file = (
                settings.data_dir / "lakehouse" / "bronze" / "dimensions" / "resources.json"
            )
            dimension_file.parent.mkdir(parents=True, exist_ok=True)
            dimension_file.write_text(
                json.dumps(
                    {
                        "retrieved_at": datetime.now(UTC).isoformat(),
                        "metric_id": "ListadoRecursos",
                        "response": dimension,
                    },
                    ensure_ascii=False,
                ),
                encoding="utf-8",
            )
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
                    Key="bronze/dimensions/resources.json",
                    Body=dimension_file.read_bytes(),
                    ContentType="application/json",
                )
    finally:
        if owns_client:
            xm.close()
    return counts


def iter_bronze_records(
    data_dir: Path, metric_ids: list[str] | None = None
) -> Iterator[dict[str, Any]]:
    """Read landed bronze windows in stable path order."""
    root = data_dir / "lakehouse" / "bronze"
    if metric_ids is None:
        files = sorted(path for path in root.glob("*/*.json") if path.parent.name != "dimensions")
    else:
        files = sorted(
            path for metric_id in metric_ids for path in (root / metric_id).glob("*.json")
        )
    for path in files:
        yield json.loads(path.read_text(encoding="utf-8"))
