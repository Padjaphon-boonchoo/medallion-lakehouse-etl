"""Silver layer: data-contract validation, standardization, and quarantine routing."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from pathlib import Path

import polars as pl

from medallion_lakehouse_etl.bronze import bronze_partition_path
from medallion_lakehouse_etl.config import Settings
from medallion_lakehouse_etl.contracts import validate_and_split


@dataclass(frozen=True)
class SilverTransformResult:
    """Outcome of transforming one Bronze partition into Silver and Quarantine."""

    batch_date: str
    silver_path: Path
    quarantine_path: Path
    bronze_rows: int
    silver_rows: int
    quarantined_rows: int
    pass_rate_pct: float


def silver_partition_path(settings: Settings, batch_date: date) -> Path:
    """Return Silver Parquet path for ``batch_date``."""
    return settings.silver_dir / f"batch_date={batch_date.isoformat()}" / "orders.parquet"


def quarantine_partition_path(settings: Settings, batch_date: date) -> Path:
    """Return Quarantine Parquet path for ``batch_date``."""
    return settings.quarantine_dir / f"batch_date={batch_date.isoformat()}" / "rejected.parquet"


def transform_to_silver(batch_date: date, settings: Settings) -> SilverTransformResult:
    """Read Bronze partition, enforce contracts, and write idempotent Silver + Quarantine Parquet."""
    bronze_file = bronze_partition_path(settings, batch_date)
    if not bronze_file.exists():
        raise FileNotFoundError(f"Bronze partition missing for {batch_date.isoformat()}: {bronze_file}")

    raw_df = pl.read_parquet(bronze_file)
    split = validate_and_split(raw_df)

    silver_file = silver_partition_path(settings, batch_date)
    silver_file.parent.mkdir(parents=True, exist_ok=True)
    split.valid_df.write_parquet(silver_file)

    quarantine_file = quarantine_partition_path(settings, batch_date)
    quarantine_file.parent.mkdir(parents=True, exist_ok=True)
    split.quarantine_df.write_parquet(quarantine_file)

    pass_rate = round((split.silver_count / split.bronze_count) * 100, 2) if split.bronze_count else 100.0
    return SilverTransformResult(
        batch_date=batch_date.isoformat(),
        silver_path=silver_file,
        quarantine_path=quarantine_file,
        bronze_rows=split.bronze_count,
        silver_rows=split.silver_count,
        quarantined_rows=split.quarantine_count,
        pass_rate_pct=pass_rate,
    )
