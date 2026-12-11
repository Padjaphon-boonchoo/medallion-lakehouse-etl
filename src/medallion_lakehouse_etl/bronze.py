"""Bronze layer: immutable raw batch persistence in partitioned Parquet."""

from __future__ import annotations

from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import polars as pl

from medallion_lakehouse_etl.config import Settings


def bronze_partition_path(settings: Settings, batch_date: date) -> Path:
    """Return Parquet file path for a specific ``batch_date`` Bronze partition."""
    return settings.bronze_dir / f"batch_date={batch_date.isoformat()}" / "orders.parquet"


def ingest_bronze_batch(
    records: list[dict[str, Any]],
    batch_date: date,
    settings: Settings,
    *,
    source_name: str = "synthetic_order_stream",
) -> tuple[Path, int]:
    """Write raw batch records idempotently to the Bronze Parquet partition."""
    target = bronze_partition_path(settings, batch_date)
    target.parent.mkdir(parents=True, exist_ok=True)

    ingested_at = datetime.now(UTC).isoformat()
    df = pl.DataFrame(records).with_columns(
        pl.lit(batch_date.isoformat()).alias("_batch_date"),
        pl.lit(ingested_at).alias("_ingested_at"),
        pl.lit(source_name).alias("_source_name"),
    )
    df.write_parquet(target)
    return target, df.height
