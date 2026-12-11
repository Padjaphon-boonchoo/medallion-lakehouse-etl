"""End-to-end idempotent Medallion ELT pipeline orchestration and backfill."""

from __future__ import annotations

import time
import uuid
from dataclasses import dataclass
from datetime import date, timedelta

from medallion_lakehouse_etl.bronze import ingest_bronze_batch
from medallion_lakehouse_etl.config import Settings
from medallion_lakehouse_etl.gold import GoldMaterializationResult, materialize_gold_marts
from medallion_lakehouse_etl.ingest import generate_raw_batch
from medallion_lakehouse_etl.lineage import RunLedgerEntry, record_pipeline_run, utc_now_iso
from medallion_lakehouse_etl.silver import SilverTransformResult, transform_to_silver


@dataclass(frozen=True)
class PipelineExecutionSummary:
    """Result of running one or more batch dates through Bronze -> Silver -> Gold."""

    batches_processed: int
    silver_results: tuple[SilverTransformResult, ...]
    gold_result: GoldMaterializationResult


def run_batch(
    batch_date: date,
    settings: Settings,
    *,
    num_orders: int = 120,
    inject_anomaly: bool = False,
    materialize_gold: bool = True,
) -> tuple[SilverTransformResult, GoldMaterializationResult | None]:
    """Run a single ``batch_date`` idempotently through Bronze -> Silver -> optional Gold."""
    start = time.perf_counter()
    raw_records = generate_raw_batch(batch_date, num_orders=num_orders, inject_anomaly=inject_anomaly)
    ingest_bronze_batch(raw_records, batch_date, settings)
    silver_res = transform_to_silver(batch_date, settings)
    gold_res = materialize_gold_marts(settings) if materialize_gold else None
    duration_ms = round((time.perf_counter() - start) * 1000, 2)

    record_pipeline_run(
        settings,
        RunLedgerEntry(
            run_id=uuid.uuid4().hex[:12],
            batch_date=batch_date.isoformat(),
            bronze_rows=silver_res.bronze_rows,
            silver_rows=silver_res.silver_rows,
            quarantined_rows=silver_res.quarantined_rows,
            pass_rate_pct=silver_res.pass_rate_pct,
            duration_ms=duration_ms,
            status="SUCCESS",
            executed_at=utc_now_iso(),
        ),
    )
    return silver_res, gold_res


def run_backfill(
    start_date: date,
    days: int,
    settings: Settings,
    *,
    num_orders_per_day: int = 120,
    anomaly_day_offset: int | None = None,
) -> PipelineExecutionSummary:
    """Execute an idempotent multi-day backfill and materialize Gold marts."""
    if days <= 0:
        raise ValueError("days must be positive")

    silver_results: list[SilverTransformResult] = []
    for offset in range(days):
        target_date = start_date + timedelta(days=offset)
        is_anomaly = anomaly_day_offset is not None and offset == anomaly_day_offset
        silver_res, _ = run_batch(
            target_date,
            settings,
            num_orders=num_orders_per_day,
            inject_anomaly=is_anomaly,
            materialize_gold=False,
        )
        silver_results.append(silver_res)

    gold_res = materialize_gold_marts(settings)
    return PipelineExecutionSummary(
        batches_processed=days,
        silver_results=tuple(silver_results),
        gold_result=gold_res,
    )
