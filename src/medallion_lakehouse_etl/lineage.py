"""Data lineage DAG metadata and DuckDB pipeline run ledger."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from typing import Any

import duckdb

from medallion_lakehouse_etl.config import Settings


@dataclass(frozen=True)
class LineageEdge:
    """Directed lineage relationship between lakehouse datasets."""

    source: str
    target: str
    layer_transition: str
    contract_rule: str


LINEAGE_EDGES: tuple[LineageEdge, ...] = (
    LineageEdge("raw_order_events", "bronze.orders", "Ingest -> Bronze", "Append metadata (_ingested_at, _batch_date)"),
    LineageEdge("bronze.orders", "silver.orders", "Bronze -> Silver", "Dedup order_id + FX USD->THB + domain contract"),
    LineageEdge(
        "bronze.orders", "quarantine.rejected", "Bronze -> Quarantine", "Isolate nulls, negative amount, bad status/dup"
    ),
    LineageEdge("silver.orders", "gold.daily_revenue", "Silver -> Gold", "Daily gross/refund/net revenue & AOV"),
    LineageEdge(
        "silver.orders", "gold.category_performance", "Silver -> Gold", "Category x Region revenue & refund rate"
    ),
    LineageEdge(
        "quarantine.rejected",
        "gold.data_quality_daily",
        "Quarantine -> Gold",
        "Daily contract pass rate & rejection counts",
    ),
)


@dataclass(frozen=True)
class RunLedgerEntry:
    """Audit record for a single batch execution."""

    run_id: str
    batch_date: str
    bronze_rows: int
    silver_rows: int
    quarantined_rows: int
    pass_rate_pct: float
    duration_ms: float
    status: str
    executed_at: str


def record_pipeline_run(settings: Settings, entry: RunLedgerEntry) -> None:
    """Persist run telemetry into DuckDB ``pipeline_runs`` table."""
    settings.lakehouse_dir.mkdir(parents=True, exist_ok=True)
    conn = duckdb.connect(str(settings.warehouse_db))
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS pipeline_runs (
                run_id VARCHAR PRIMARY KEY,
                batch_date VARCHAR NOT NULL,
                bronze_rows INTEGER NOT NULL,
                silver_rows INTEGER NOT NULL,
                quarantined_rows INTEGER NOT NULL,
                pass_rate_pct DOUBLE NOT NULL,
                duration_ms DOUBLE NOT NULL,
                status VARCHAR NOT NULL,
                executed_at VARCHAR NOT NULL
            );
            """
        )
        conn.execute(
            "INSERT INTO pipeline_runs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                entry.run_id,
                entry.batch_date,
                entry.bronze_rows,
                entry.silver_rows,
                entry.quarantined_rows,
                entry.pass_rate_pct,
                entry.duration_ms,
                entry.status,
                entry.executed_at,
            ],
        )
    finally:
        conn.close()


def get_pipeline_runs(settings: Settings, limit: int = 30) -> list[dict[str, Any]]:
    """Fetch recent pipeline runs ordered newest-first."""
    if not settings.warehouse_db.exists():
        return []
    conn = duckdb.connect(str(settings.warehouse_db), read_only=True)
    try:
        exists = conn.execute(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = 'pipeline_runs'"
        ).fetchone()[0]
        if not exists:
            return []
        cursor = conn.execute("SELECT * FROM pipeline_runs ORDER BY executed_at DESC LIMIT ?", [limit])
        cols = [d[0] for d in cursor.description]
        return [dict(zip(cols, row, strict=True)) for row in cursor.fetchall()]
    finally:
        conn.close()


def get_lineage_graph() -> list[dict[str, str]]:
    """Return serializable lineage DAG edges."""
    return [asdict(edge) for edge in LINEAGE_EDGES]


def utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 format."""
    return datetime.now(UTC).isoformat()
