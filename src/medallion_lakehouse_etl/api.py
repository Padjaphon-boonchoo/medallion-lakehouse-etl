"""FastAPI service exposing Medallion Lakehouse marts, lineage, run ledger, and triggers."""

from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import date
from typing import Any

import duckdb
from fastapi import FastAPI, HTTPException, status
from pydantic import BaseModel, Field

from medallion_lakehouse_etl import __version__
from medallion_lakehouse_etl.config import Settings
from medallion_lakehouse_etl.lineage import get_lineage_graph, get_pipeline_runs
from medallion_lakehouse_etl.pipeline import run_backfill
from medallion_lakehouse_etl.reporter import generate_quality_report


class BackfillRequest(BaseModel):
    """Trigger payload for an idempotent multi-day backfill."""

    start_date: date = Field(default=date(2026, 12, 1))
    days: int = Field(default=7, ge=1, le=31)
    orders_per_day: int = Field(default=120, ge=10, le=5000)
    anomaly_day_offset: int | None = Field(default=5, ge=0, le=30)


def _query_duckdb(settings: Settings, sql: str) -> list[dict[str, Any]]:
    if not settings.warehouse_db.exists():
        return []
    conn = duckdb.connect(str(settings.warehouse_db), read_only=True)
    try:
        cursor = conn.execute(sql)
        cols = [d[0] for d in cursor.description]
        return [dict(zip(cols, row, strict=True)) for row in cursor.fetchall()]
    except duckdb.Error:
        return []
    finally:
        conn.close()


def create_app(settings: Settings | None = None) -> FastAPI:
    """Create and configure the Medallion Lakehouse FastAPI app."""
    resolved = settings or Settings.from_env()

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        if not resolved.warehouse_db.exists():
            run_backfill(date(2026, 12, 1), 7, resolved, anomaly_day_offset=5)
        yield

    app = FastAPI(
        title="Medallion Lakehouse ETL API",
        description="Idempotent Bronze-Silver-Gold ELT Lakehouse on Polars, DuckDB, and Parquet.",
        version=__version__,
        lifespan=lifespan,
    )

    @app.get("/health", tags=["system"])
    def health() -> dict[str, Any]:
        runs = get_pipeline_runs(resolved, limit=5)
        return {
            "status": "ok",
            "version": __version__,
            "warehouse_ready": resolved.warehouse_db.exists(),
            "recent_runs": len(runs),
        }

    @app.get("/lineage", tags=["metadata"])
    def lineage() -> list[dict[str, str]]:
        return get_lineage_graph()

    @app.get("/runs", tags=["metadata"])
    def runs(limit: int = 30) -> list[dict[str, Any]]:
        return get_pipeline_runs(resolved, limit=limit)

    @app.get("/marts/daily-revenue", tags=["gold"])
    def daily_revenue() -> list[dict[str, Any]]:
        return _query_duckdb(resolved, "SELECT * FROM gold_daily_revenue ORDER BY order_date")

    @app.get("/marts/category-performance", tags=["gold"])
    def category_performance() -> list[dict[str, Any]]:
        return _query_duckdb(resolved, "SELECT * FROM gold_category_performance ORDER BY net_revenue_thb DESC")

    @app.get("/quality-report", tags=["quality"])
    def quality_report() -> dict[str, Any]:
        return generate_quality_report(resolved)

    @app.post("/run-backfill", tags=["pipeline"])
    def trigger_backfill(payload: BackfillRequest) -> dict[str, Any]:
        if payload.anomaly_day_offset is not None and payload.anomaly_day_offset >= payload.days:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail="anomaly_day_offset must be smaller than days.",
            )
        summary = run_backfill(
            payload.start_date,
            payload.days,
            resolved,
            num_orders_per_day=payload.orders_per_day,
            anomaly_day_offset=payload.anomaly_day_offset,
        )
        return {
            "batches_processed": summary.batches_processed,
            "gold_daily_revenue_rows": summary.gold_result.daily_revenue_rows,
            "gold_category_rows": summary.gold_result.category_performance_rows,
            "gold_dq_rows": summary.gold_result.data_quality_rows,
        }

    return app


app = create_app()
