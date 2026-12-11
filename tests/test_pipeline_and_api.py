"""Integration tests for idempotent backfills, Gold marts, anomaly reporter, FastAPI, and Streamlit."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import duckdb
from fastapi.testclient import TestClient
from streamlit.testing.v1 import AppTest

from medallion_lakehouse_etl.api import create_app
from medallion_lakehouse_etl.config import Settings
from medallion_lakehouse_etl.lineage import get_pipeline_runs
from medallion_lakehouse_etl.pipeline import run_backfill, run_batch
from medallion_lakehouse_etl.reporter import generate_quality_report


def test_idempotent_re_run_does_not_duplicate_silver_or_gold(tmp_path: Path) -> None:
    settings = Settings(lakehouse_dir=tmp_path / "lh")
    target = date(2026, 12, 1)

    first_silver, first_gold = run_batch(target, settings, num_orders=100)
    second_silver, second_gold = run_batch(target, settings, num_orders=100)

    assert first_silver.silver_rows == second_silver.silver_rows
    assert 0 < first_silver.silver_rows < 100
    assert first_gold is not None and second_gold is not None
    assert first_gold.daily_revenue_rows == second_gold.daily_revenue_rows == 1

    conn = duckdb.connect(str(settings.warehouse_db), read_only=True)
    try:
        silver_count = conn.execute("SELECT COUNT(*) FROM silver_orders").fetchone()[0]
    finally:
        conn.close()
    assert silver_count == first_silver.silver_rows
    assert len(get_pipeline_runs(settings)) == 2


def test_backfill_and_anomaly_detection(tmp_path: Path) -> None:
    settings = Settings(lakehouse_dir=tmp_path / "lh_backfill")
    summary = run_backfill(date(2026, 12, 1), 7, settings, num_orders_per_day=120, anomaly_day_offset=5)
    assert summary.batches_processed == 7
    assert summary.gold_result.daily_revenue_rows == 7
    assert summary.gold_result.data_quality_rows == 7

    report = generate_quality_report(settings)
    assert report["mode"] == "offline"
    assert len(report["anomalies"]) >= 1
    assert any(a["order_date"] == "2026-12-06" for a in report["anomalies"])


def test_fastapi_and_streamlit_e2e(tmp_path: Path, monkeypatch) -> None:
    lh_dir = tmp_path / "lh_api"
    settings = Settings(lakehouse_dir=lh_dir)
    app = create_app(settings)

    with TestClient(app) as client:
        health = client.get("/health")
        assert health.status_code == 200
        assert health.json()["warehouse_ready"] is True

        lineage = client.get("/lineage")
        assert lineage.status_code == 200
        assert len(lineage.json()) == 6

        daily = client.get("/marts/daily-revenue")
        assert daily.status_code == 200
        assert len(daily.json()) == 7

        report = client.get("/quality-report")
        assert report.status_code == 200
        assert len(report.json()["anomalies"]) >= 1

        trigger = client.post(
            "/run-backfill",
            json={"start_date": "2026-12-01", "days": 3, "orders_per_day": 50, "anomaly_day_offset": 1},
        )
        assert trigger.status_code == 200
        assert trigger.json()["batches_processed"] == 3

    monkeypatch.setenv("LAKEHOUSE_DIR", str(tmp_path / "lh_ui"))
    app_path = Path(__file__).resolve().parent.parent / "app.py"
    at = AppTest.from_file(app_path, default_timeout=15)
    at.run()
    assert not at.exception
    assert len(at.dataframe) >= 4
