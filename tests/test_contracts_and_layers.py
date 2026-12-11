"""Unit tests for Polars data contracts, quarantine routing, and FX normalization."""

from __future__ import annotations

import polars as pl
import pytest

from medallion_lakehouse_etl.contracts import FX_USD_TO_THB, DataContractSchemaError, validate_and_split


def test_missing_columns_raises_schema_error() -> None:
    df = pl.DataFrame({"order_id": ["ORD-1"]})
    with pytest.raises(DataContractSchemaError):
        validate_and_split(df)


def test_contracts_split_valid_and_quarantine_reasons() -> None:
    df = pl.DataFrame(
        {
            "order_id": ["ORD-1", "ORD-1", "ORD-2", "ORD-3", "ORD-4", "ORD-5", "ORD-6"],
            "customer_id": ["C1", "C1", None, "C3", "C4", "C5", "C6"],
            "category": ["Electronics"] * 7,
            "region": ["Bangkok"] * 7,
            "amount": [100.0, 120.0, 500.0, -10.0, 200.0, 300.0, 10.0],
            "currency": ["usd", "USD", "THB", "THB", "EUR", "THB", "THB"],
            "status": [" paid ", "PAID", "PAID", "PAID", "PAID", "BAD_STATUS", "REFUNDED"],
            "event_ts": [
                "2026-12-01T08:00:00+00:00",
                "2026-12-01T09:00:00+00:00",  # newer duplicate wins
                "2026-12-01T08:10:00+00:00",
                "2026-12-01T08:20:00+00:00",
                "2026-12-01T08:30:00+00:00",
                "2026-12-01T08:40:00+00:00",
                "2026-12-01T08:50:00+00:00",
            ],
        }
    )

    res = validate_and_split(df)
    assert res.bronze_count == 7
    assert res.silver_count == 2  # ORD-1 (newer) + ORD-6
    assert res.quarantine_count == 5

    ord1 = res.valid_df.filter(pl.col("order_id") == "ORD-1").to_dicts()[0]
    assert ord1["amount_thb"] == round(120.0 * FX_USD_TO_THB, 2)
    assert ord1["currency"] == "USD"
    assert ord1["status"] == "PAID"

    reasons = set(res.quarantine_df["rejection_reason"].to_list())
    assert reasons == {
        "DUPLICATE_ORDER_ID",
        "MISSING_CUSTOMER_ID",
        "INVALID_AMOUNT",
        "UNSUPPORTED_CURRENCY",
        "INVALID_STATUS",
    }
