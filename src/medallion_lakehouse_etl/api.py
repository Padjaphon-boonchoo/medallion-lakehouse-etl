"""FastAPI service exposing Medallion Lakehouse marts, lineage, run ledger, and triggers."""

from __future__ import annotations

import logging
import secrets
from contextlib import asynccontextmanager
from datetime import date
from typing import Annotated, Any

import duckdb
from fastapi import Depends, FastAPI, Header, HTTPException, status
from pydantic import BaseModel, Field

from medallion_lakehouse_etl import __version__
from medallion_lakehouse_etl.config import Settings
from medallion_lakehouse_etl.lineage import get_lineage_graph, get_pipeline_runs
from medallion_lakehouse_etl.pipeline import run_backfill
from medallion_lakehouse_etl.reporter import generate_quality_report

logger = logging.getLogger(__name__)

MIN_START_DATE = date(2000, 1, 1)
MAX_START_DATE = date(2099, 12, 1)
MAX_BACKFILL_ORDERS = 50_000  # cap on days * orders_per_day per request


class BackfillRequest(BaseModel):
    """Trigger payload for an idempotent multi-day backfill."""

    start_date: date = Field(default=date(2026, 12, 1), ge=MIN_START_DATE, le=MAX_START_DATE)
    days: int = Field(default=7, ge=1, le=31)
    orders_per_day: int = Field(default=120, ge=10, le=5000)
    anomaly_day_offset: int | None = Field(default=5, ge=0, le=30)


def _query_duckdb(settings: Settings, sql: str) -> list[dict[str, Any]]:
    """Run a read-only query; surface warehouse problems as 503 instead of an empty result."""
    if not settings.warehouse_db.exists():
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Warehouse not initialized yet; run a backfill first.",
        )
    try:
        conn = duckdb.connect(str(settings.warehouse_db), read_only=True)
    except duckdb.Error as exc:
        logger.exception("Could not open DuckDB warehouse at %s", settings.warehouse_db)
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail="Warehouse unavailable.") from exc
    try:
        cursor = conn.execute(sql)
        cols = [d[0] for d in cursor.description]
        return [dict(zip(cols, row, strict=True)) for row in cursor.fetchall()]
    except duckdb.Error as exc:
        logger.exception("DuckDB query failed: %s", sql)
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail="Warehouse query failed.") from exc
    finally:
        conn.close()


def _make_token_guard(settings: Settings):
    """Return a dependency enforcing ``LAKEHOUSE_API_TOKEN`` when it is configured."""

    def guard(
        authorization: Annotated[str | None, Header()] = None,
        x_api_token: Annotated[str | None, Header()] = None,
    ) -> None:
        expected = settings.api_token
        if not expected:
            return
        supplied = x_api_token
        if authorization and authorization.lower().startswith("bearer "):
            supplied = authorization[7:].strip()
        if not supplied or not secrets.compare_digest(supplied.encode(), expected.encode()):
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Missing or invalid API token.",
                headers={"WWW-Authenticate": "Bearer"},
            )

    return guard


def create_app(settings: Settings | None = None) -> FastAPI:
    """Create and configure the Medallion Lakehouse FastAPI app."""
    resolved = settings or Settings.from_env()
    require_token = _make_token_guard(resolved)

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

    @app.post("/run-backfill", tags=["pipeline"], dependencies=[Depends(require_token)])
    def trigger_backfill(payload: BackfillRequest) -> dict[str, Any]:
        if payload.days * payload.orders_per_day > MAX_BACKFILL_ORDERS:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail=f"days * orders_per_day must be <= {MAX_BACKFILL_ORDERS}.",
            )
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
