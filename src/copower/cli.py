"""Command-line entry point for batch and replay workflows."""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date

from copower.ingest.xm import XMClient, load_metrics
from copower.lakehouse import build_silver
from copower.logging_config import configure_logging
from copower.quality.checks import write_quality_report
from copower.settings import settings


def main() -> None:
    """Parse and run the requested workflow."""
    parser = argparse.ArgumentParser(prog="copower")
    subparsers = parser.add_subparsers(dest="command", required=True)
    backfill = subparsers.add_parser("backfill", help="download XM metrics into bronze")
    backfill.add_argument(
        "--start", type=date.fromisoformat, default=date.fromisoformat(settings.xm_start_date)
    )
    backfill.add_argument(
        "--end",
        type=date.fromisoformat,
        default=date.fromisoformat(settings.xm_end_date) if settings.xm_end_date else date.today(),
    )
    backfill.add_argument("--metrics", nargs="+", default=None)
    update = subparsers.add_parser(
        "update",
        help="download what is new since the last load, plus the days XM may still correct",
    )
    update.add_argument("--metrics", nargs="+", default=None)
    transform = subparsers.add_parser("transform", help="merge new bronze windows into silver")
    transform.add_argument(
        "--full", action="store_true", help="rebuild silver from every bronze window"
    )
    subparsers.add_parser("check", help="run the silver data-quality checks")
    subparsers.add_parser("oni", help="download NOAA's Oceanic Niño Index")
    subparsers.add_parser("gold", help="build and test the dbt marts")
    subparsers.add_parser("catalog", help="print the live XM metric catalog")
    subparsers.add_parser("analyze", help="compute the published findings and figures")
    replay = subparsers.add_parser("replay", help="replay landed hourly events to Kafka")
    replay.add_argument("--speed", type=float, default=3600.0)
    consume = subparsers.add_parser("consume", help="consume contract-checked Kafka events")
    consume.add_argument("--max-messages", type=int, default=None)
    args = parser.parse_args()
    configure_logging()
    if args.command == "catalog":
        client = XMClient()
        try:
            print(json.dumps([m.__dict__ for m in client.catalog()], ensure_ascii=False, indent=2))
        finally:
            client.close()
    elif args.command == "backfill":
        print(json.dumps(load_metrics(args.metrics, args.start, args.end), indent=2))
    elif args.command == "update":
        print(json.dumps(load_metrics(args.metrics, incremental=True), indent=2))
    elif args.command == "transform":
        print(json.dumps(build_silver(full=args.full), indent=2))
    elif args.command == "check":
        report = write_quality_report()
        print(json.dumps(report, indent=2, default=str))
        if not report["passed"]:
            sys.exit(1)
    elif args.command == "oni":
        from copower.analysis.enso import refresh_oni

        print(json.dumps({"seasons": refresh_oni()}, indent=2))
    elif args.command == "gold":
        from copower.gold import build_gold

        build_gold()
    elif args.command == "analyze":
        from copower.analysis.run import run_analysis

        print(json.dumps(run_analysis(), indent=2, default=str))
    elif args.command == "replay":
        from copower.streaming.replay import replay_bronze

        print(json.dumps({"published": replay_bronze(args.speed)}, indent=2))
    elif args.command == "consume":
        from copower.streaming.consume import consume_events

        print(json.dumps({"consumed": consume_events(args.max_messages)}, indent=2))
