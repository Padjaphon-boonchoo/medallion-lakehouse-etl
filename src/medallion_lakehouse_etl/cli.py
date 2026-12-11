"""CLI entrypoint for running Medallion Lakehouse backfills and quality reports."""

from __future__ import annotations

import argparse
import json
from datetime import date

from medallion_lakehouse_etl.config import Settings
from medallion_lakehouse_etl.pipeline import run_backfill
from medallion_lakehouse_etl.reporter import generate_quality_report


def main() -> None:
    """Run an idempotent Medallion Lakehouse backfill and output JSON metrics."""
    parser = argparse.ArgumentParser(description="Run Medallion ELT Lakehouse backfill.")
    parser.add_argument("--start", default="2026-12-01", help="Start batch date (YYYY-MM-DD).")
    parser.add_argument("--days", type=int, default=7, help="Number of daily partitions to process.")
    parser.add_argument("--orders", type=int, default=120, help="Orders per daily batch.")
    parser.add_argument(
        "--anomaly-day",
        type=int,
        default=5,
        help="0-based day offset to inject a refund/revenue anomaly (-1 to disable).",
    )
    args = parser.parse_args()

    settings = Settings.from_env()
    anomaly_offset = None if args.anomaly_day < 0 else args.anomaly_day
    summary = run_backfill(
        date.fromisoformat(args.start),
        args.days,
        settings,
        num_orders_per_day=args.orders,
        anomaly_day_offset=anomaly_offset,
    )
    report = generate_quality_report(settings)

    payload = {
        "batches_processed": summary.batches_processed,
        "gold_daily_revenue_rows": summary.gold_result.daily_revenue_rows,
        "gold_category_rows": summary.gold_result.category_performance_rows,
        "gold_dq_rows": summary.gold_result.data_quality_rows,
        "quality_report": report,
    }
    print(json.dumps(payload, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
