"""Polars schema & domain data contract enforcement with quarantine routing."""

from __future__ import annotations

from dataclasses import dataclass

import polars as pl

SUPPORTED_CURRENCIES: frozenset[str] = frozenset({"THB", "USD"})
SUPPORTED_STATUSES: frozenset[str] = frozenset({"PAID", "PENDING", "REFUNDED", "CANCELLED"})
REQUIRED_COLUMNS: tuple[str, ...] = (
    "order_id",
    "customer_id",
    "category",
    "region",
    "amount",
    "currency",
    "status",
    "event_ts",
)
FX_USD_TO_THB = 34.5


class DataContractSchemaError(ValueError):
    """Raised when an incoming Bronze batch is missing required contract columns."""


@dataclass(frozen=True)
class ContractSplitResult:
    """Result of enforcing data contracts on a Bronze DataFrame."""

    valid_df: pl.DataFrame
    quarantine_df: pl.DataFrame
    bronze_count: int
    silver_count: int
    quarantine_count: int


def validate_and_split(raw_df: pl.DataFrame) -> ContractSplitResult:
    """Validate Bronze records against schema/domain contracts and isolate invalid rows.

    Validates required columns, normalizes text fields, separates rows failing domain rules
    into ``quarantine_df`` with an explicit ``rejection_reason``, and deduplicates ``order_id``
    keeping the latest ``event_ts`` (routing older duplicate deliveries to quarantine).
    """
    missing = [col for col in REQUIRED_COLUMNS if col not in raw_df.columns]
    if missing:
        raise DataContractSchemaError(f"Bronze batch missing required columns: {', '.join(missing)}")

    bronze_count = raw_df.height
    if bronze_count == 0:
        empty_valid = raw_df.with_columns(
            pl.lit(0.0).alias("amount_thb"),
            pl.lit("").alias("order_date"),
        )
        empty_quarantine = raw_df.with_columns(pl.lit("").alias("rejection_reason"))
        return ContractSplitResult(empty_valid, empty_quarantine, 0, 0, 0)

    normalized = raw_df.with_columns(
        pl.col("order_id").cast(pl.String).str.strip_chars().alias("order_id"),
        pl.col("customer_id").cast(pl.String).str.strip_chars().alias("customer_id"),
        pl.col("category").cast(pl.String).str.strip_chars().alias("category"),
        pl.col("region").cast(pl.String).str.strip_chars().alias("region"),
        pl.col("amount").cast(pl.Float64, strict=False).alias("amount"),
        pl.col("currency").cast(pl.String).str.strip_chars().str.to_uppercase().alias("currency"),
        pl.col("status").cast(pl.String).str.strip_chars().str.to_uppercase().alias("status"),
        pl.col("event_ts").cast(pl.String).alias("event_ts"),
        pl.arange(0, pl.len()).alias("_row_seq"),
    )

    reason_expr = (
        pl.when(pl.col("order_id").is_null() | (pl.col("order_id") == ""))
        .then(pl.lit("MISSING_ORDER_ID"))
        .when(pl.col("customer_id").is_null() | (pl.col("customer_id") == ""))
        .then(pl.lit("MISSING_CUSTOMER_ID"))
        .when(pl.col("amount").is_null() | (pl.col("amount") <= 0.0))
        .then(pl.lit("INVALID_AMOUNT"))
        .when(~pl.col("currency").is_in(list(SUPPORTED_CURRENCIES)))
        .then(pl.lit("UNSUPPORTED_CURRENCY"))
        .when(~pl.col("status").is_in(list(SUPPORTED_STATUSES)))
        .then(pl.lit("INVALID_STATUS"))
        .otherwise(pl.lit(None))
    )

    evaluated = normalized.with_columns(reason_expr.alias("rejection_reason"))
    domain_failed = evaluated.filter(pl.col("rejection_reason").is_not_null())
    domain_passed = evaluated.filter(pl.col("rejection_reason").is_null()).drop("rejection_reason")

    # Sort descending by event_ts + _row_seq so the newest event per order_id wins
    ranked = domain_passed.sort(["event_ts", "_row_seq"], descending=[True, True]).with_columns(
        pl.col("order_id").cum_count().over("order_id").alias("_dup_rank")
    )

    dup_failed = (
        ranked.filter(pl.col("_dup_rank") > 1)
        .drop("_dup_rank")
        .with_columns(pl.lit("DUPLICATE_ORDER_ID").alias("rejection_reason"))
    )
    winners = ranked.filter(pl.col("_dup_rank") == 1).drop(["_dup_rank", "_row_seq"])

    valid_df = winners.with_columns(
        pl.when(pl.col("currency") == "USD")
        .then((pl.col("amount") * FX_USD_TO_THB).round(2))
        .otherwise(pl.col("amount").round(2))
        .alias("amount_thb"),
        pl.col("event_ts").str.slice(0, 10).alias("order_date"),
    ).sort("order_id")

    quarantine_df = pl.concat(
        [domain_failed.drop("_row_seq"), dup_failed.drop("_row_seq")],
        how="diagonal",
    )

    return ContractSplitResult(
        valid_df=valid_df,
        quarantine_df=quarantine_df,
        bronze_count=bronze_count,
        silver_count=valid_df.height,
        quarantine_count=quarantine_df.height,
    )
