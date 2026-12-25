"""Incremental loads must never leave a gap, whatever happened to the previous runs."""

import json
from datetime import date
from pathlib import Path

import httpx
import pytest
from conftest import PRICE, hourly

from copower.ingest.xm import XMClient, incremental_start, load_metrics, next_watermark

CATALOG = {
    "Items": [
        {
            "ListEntities": [
                {
                    "Values": {
                        "MetricId": PRICE.metric_id,
                        "MetricName": PRICE.metric_name,
                        "Entity": PRICE.entity,
                        "MaxDays": PRICE.max_days,
                        "Type": PRICE.metric_type,
                        "MetricUnits": PRICE.units,
                    }
                }
            ]
        }
    ]
}


class FakeXM:
    """Answer like XM and remember which days were requested."""

    def __init__(self) -> None:
        self.requests: list[tuple[str, str]] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if request.url.path == "/Lists":
            return httpx.Response(200, json=CATALOG)
        body = json.loads(request.content)
        self.requests.append((body["StartDate"], body["EndDate"]))
        return httpx.Response(
            200, json={"Items": [hourly(body["StartDate"], 1), hourly(body["EndDate"], 1)]}
        )

    def client(self) -> XMClient:
        return XMClient(transport=httpx.MockTransport(self), delay_seconds=0, max_retries=0)


def watermark(root: Path) -> str:
    path = root / "lakehouse" / "watermarks.json"
    return str(json.loads(path.read_text(encoding="utf-8"))["PrecBolsNaci"])


def test_an_incremental_load_resumes_where_the_data_stopped(data_dir: Path) -> None:
    xm = FakeXM()
    load_metrics(["PrecBolsNaci"], date(2024, 1, 1), date(2024, 1, 31), xm.client())
    assert watermark(data_dir) == "2024-01-31"
    xm.requests.clear()
    # The scheduler was down for two months.
    load_metrics(["PrecBolsNaci"], end=date(2024, 3, 31), client=xm.client(), incremental=True)
    assert xm.requests[0][0] == "2024-01-01"
    assert xm.requests[-1][1] == "2024-03-31"
    assert watermark(data_dir) == "2024-03-31"


def test_recent_days_are_read_again_because_xm_corrects_them() -> None:
    assert incremental_start(date(2024, 3, 31), date(2024, 4, 1), 31) == date(2024, 3, 1)
    assert incremental_start(None, date(2024, 3, 31), 31) == date(2024, 3, 1)


@pytest.mark.parametrize(
    ("start", "observed", "expected"),
    [
        (date(2016, 5, 1), date(2016, 5, 1), date(2024, 1, 31)),  # old backfill: do not go back
        (date(2024, 3, 1), date(2024, 3, 5), date(2024, 1, 31)),  # isolated day: do not skip
        (date(2024, 2, 1), date(2024, 2, 10), date(2024, 2, 10)),  # adjacent: advance
    ],
)
def test_backfills_only_advance_an_adjacent_watermark(
    start: date, observed: date, expected: date
) -> None:
    assert next_watermark(date(2024, 1, 31), start, observed) == expected


def test_a_one_day_reload_keeps_the_monthly_window(data_dir: Path) -> None:
    xm = FakeXM()
    load_metrics(["PrecBolsNaci"], date(2024, 1, 1), date(2024, 1, 31), xm.client())
    load_metrics(["PrecBolsNaci"], date(2024, 1, 1), date(2024, 1, 1), xm.client())
    folder = data_dir / "lakehouse" / "bronze" / "PrecBolsNaci"
    assert sorted(path.name for path in folder.glob("*.json")) == [
        "2024-01-01_2024-01-01.json",
        "2024-01-01_2024-01-31.json",
    ]


def test_a_rejected_request_is_audited_and_not_repeated(data_dir: Path) -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        if request.url.path == "/Lists":
            return httpx.Response(200, json=CATALOG)
        calls += 1
        return httpx.Response(400)

    client = XMClient(transport=httpx.MockTransport(handler), delay_seconds=0, max_retries=5)
    with pytest.raises(httpx.HTTPStatusError):
        load_metrics(["PrecBolsNaci"], date(2024, 1, 1), date(2024, 1, 2), client)
    assert calls == 1
    entry = json.loads((data_dir / "load_audit.jsonl").read_text(encoding="utf-8"))
    assert entry["status"] == "failure"
