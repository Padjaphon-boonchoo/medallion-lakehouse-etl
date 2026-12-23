"""Regression tests for cross-partition dedupe, leave-one-out anomalies, and API hardening."""

from __future__ import annotations

import math
from datetime import date
from pathlib import Path

import duckdb
import pytest
from fastapi.testclient import TestClient

from medallion_lakehouse_etl.api import create_app
from medallion_lakehouse_etl.bronze import ingest_bronze_batch
from medallion_lakehouse_etl.config import Settings
from medallion_lakehouse_etl.gold import materialize_gold_marts
from medallion_lakehouse_etl.pipeline import run_backfill
from medallion_lakehouse_etl.reporter import leave_one_out_z
from medallion_lakehouse_etl.silver import transform_to_silver


def _order(order_id: str, amount: float, ts: str, status: str = "PAID") -> dict[str, object]:
    return {
        "order_id": order_id,
        "customer_id": "CUST-1001",
        "category": "Home",
        "region": "Bangkok",
        "amount": amount,
        "currency": "THB",
        "status": status,
        "event_ts": ts,
    }


def test_gold_dedupes_order_id_across_batch_partitions(tmp_path: Path) -> None:
    settings = Settings(lakehouse_dir=tmp_path / "lh")
    day1, day2 = date(2026, 12, 1), date(2026, 12, 2)
    # SYN-1 is re-delivered in the next day's batch with a newer event (status change).
    ingest_bronze_batch(
        [_order("SYN-1", 100.0, "2026-12-01T09:00:00+00:00"), _order("SYN-2", 50.0, "2026-12-01T10:00:00+00:00")],
        day1,
        settings,
    )
    ingest_bronze_batch(
        [_order("SYN-1", 100.0, "2026-12-01T09:30:00+00:00", status="REFUNDED")],
        day2,
        settings,
    )
    transform_to_silver(day1, settings)
    transform_to_silver(day2, settings)
    materialize_gold_marts(settings)

    conn = duckdb.connect(str(settings.warehouse_db), read_only=True)
    try:
        total, paid, refunded, net = conn.execute(
            "SELECT SUM(total_orders), SUM(paid_orders), SUM(refunded_orders), SUM(net_revenue_thb) "
            "FROM gold_daily_revenue"
        ).fetchone()
        cat_total = conn.execute("SELECT SUM(total_orders) FROM gold_category_performance").fetchone()[0]
    finally:
        conn.close()

    assert total == 2  # SYN-1 counted once, not twice
    assert cat_total == 2
    assert (paid, refunded) == (1, 1)  # latest event (REFUNDED) wins
    assert net == pytest.approx(50.0 - 100.0)


def test_leave_one_out_z_is_not_capped_by_sample_size() -> None:
    values = [100.0, 101.0, 99.0, 100.5, 99.5, 10.0, 100.0]
    n = len(values)
    mean = sum(values) / n
    pop_std = math.sqrt(sum((v - mean) ** 2 for v in values) / n)
    pop_z = (values[5] - mean) / pop_std
    assert abs(pop_z) <= math.sqrt(n - 1) + 1e-9  # old method is capped at sqrt(n-1) ~= 2.45

    scored = leave_one_out_z(values[5], values[:5] + values[6:])
    assert scored is not None
    z, baseline_mean = scored
    assert z < -50
    assert baseline_mean == pytest.approx(100.0)
    assert leave_one_out_z(5.0, [1.0, 1.0, 1.0]) is None


def test_backfill_flags_only_the_injected_anomaly_day(tmp_path: Path) -> None:
    from medallion_lakehouse_etl.reporter import detect_daily_anomalies

    settings = Settings(lakehouse_dir=tmp_path / "lh")
    run_backfill(date(2026, 12, 1), 7, settings, anomaly_day_offset=5)
    anomalies = detect_daily_anomalies(settings)
    assert {a.order_date for a in anomalies} == {"2026-12-06"}
    assert {a.metric for a in anomalies} == {"net_revenue_thb", "refund_rate_pct"}


def test_marts_return_503_when_warehouse_query_fails(tmp_path: Path) -> None:
    settings = Settings(lakehouse_dir=tmp_path / "lh")
    with TestClient(create_app(settings)) as client:
        conn = duckdb.connect(str(settings.warehouse_db))
        try:
            conn.execute("DROP TABLE gold_daily_revenue")
        finally:
            conn.close()
        resp = client.get("/marts/daily-revenue")
        assert resp.status_code == 503
        settings.warehouse_db.unlink()
        assert client.get("/marts/category-performance").status_code == 503


def test_run_backfill_validates_inputs_and_caps_work(tmp_path: Path) -> None:
    settings = Settings(lakehouse_dir=tmp_path / "lh")
    with TestClient(create_app(settings)) as client:
        too_big = client.post("/run-backfill", json={"days": 31, "orders_per_day": 5000, "anomaly_day_offset": None})
        assert too_big.status_code == 422
        bad_date = client.post(
            "/run-backfill", json={"start_date": "1900-01-01", "days": 1, "anomaly_day_offset": None}
        )
        assert bad_date.status_code == 422
        garbage = client.post("/run-backfill", json={"start_date": "not-a-date"})
        assert garbage.status_code == 422


def test_run_backfill_requires_token_when_configured(tmp_path: Path) -> None:
    settings = Settings(lakehouse_dir=tmp_path / "lh", api_token="synthetic-test-token")
    body = {"start_date": "2026-12-01", "days": 1, "orders_per_day": 10, "anomaly_day_offset": None}
    with TestClient(create_app(settings)) as client:
        assert client.post("/run-backfill", json=body).status_code == 401
        wrong = client.post("/run-backfill", json=body, headers={"Authorization": "Bearer nope"})
        assert wrong.status_code == 401
        ok = client.post("/run-backfill", json=body, headers={"Authorization": "Bearer synthetic-test-token"})
        assert ok.status_code == 200
        alt = client.post("/run-backfill", json=body, headers={"X-API-Token": "synthetic-test-token"})
        assert alt.status_code == 200
        assert client.get("/health").status_code == 200  # read routes stay open


def test_settings_reads_api_token_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LAKEHOUSE_API_TOKEN", "  synthetic  ")
    assert Settings.from_env().api_token == "synthetic"
    monkeypatch.setenv("LAKEHOUSE_API_TOKEN", "")
    assert Settings.from_env().api_token is None
