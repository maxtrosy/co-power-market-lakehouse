from datetime import date

import httpx

from copower.ingest.xm import Metric, XMClient, date_windows, iter_bronze_records


def test_date_windows_respect_inclusive_api_limit() -> None:
    actual = date_windows(date(2024, 1, 1), date(2024, 2, 2), 31)
    assert actual == [(date(2024, 1, 1), date(2024, 1, 31)), (date(2024, 2, 1), date(2024, 2, 2))]


def test_client_posts_catalog_and_parses_metric() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/Lists"
        return httpx.Response(
            200,
            json={
                "Items": [
                    {
                        "ListEntities": [
                            {
                                "Values": {
                                    "MetricId": "PrecBolsNaci",
                                    "MetricName": "Precio Bolsa Nacional",
                                    "Entity": "Sistema",
                                    "MaxDays": 31,
                                    "Type": "HourlyEntities",
                                    "MetricUnits": "COP/kWh",
                                    "MetricDescription": "Precio",
                                }
                            }
                        ]
                    }
                ]
            },
        )

    client = XMClient(transport=httpx.MockTransport(handler), delay_seconds=0)
    assert client.catalog() == [
        Metric(
            "PrecBolsNaci",
            "Precio Bolsa Nacional",
            "Sistema",
            31,
            "HourlyEntities",
            "COP/kWh",
            "Precio",
        )
    ]


def test_retries_server_error_then_succeeds() -> None:
    calls = 0

    def handler(_: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(503) if calls == 1 else httpx.Response(200, json={"ok": True})

    client = XMClient(transport=httpx.MockTransport(handler), max_retries=1, delay_seconds=0)
    assert client.post("Lists", {}) == {"ok": True}
    assert calls == 2


def test_bronze_reader_skips_dimension_snapshot(tmp_path) -> None:
    bronze = tmp_path / "lakehouse" / "bronze"
    (bronze / "PrecBolsNaci").mkdir(parents=True)
    (bronze / "dimensions").mkdir()
    (bronze / "PrecBolsNaci" / "2024-01-01.json").write_text('{"response":{}}', encoding="utf-8")
    (bronze / "dimensions" / "resources.json").write_text('{"response":{}}', encoding="utf-8")
    assert len(list(iter_bronze_records(tmp_path))) == 1
