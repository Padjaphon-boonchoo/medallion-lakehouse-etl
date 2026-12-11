# Medallion Lakehouse ETL

Idempotent **Bronze -> Silver (+ Quarantine) -> Gold** ELT Data Platform built with **Polars**, **DuckDB**, **Parquet**, **Schema & Domain Data Contracts**, **Lineage Tracking**, and **AI Anomaly Reporting**.

[![CI](https://github.com/Padjaphon-boonchoo/medallion-lakehouse-etl/actions/workflows/ci.yml/badge.svg)](https://github.com/Padjaphon-boonchoo/medallion-lakehouse-etl/actions/workflows/ci.yml)

> Sixth project in my portfolio, adding core **Data Engineering** rigor (idempotent partition backfills, quarantine routing, deduplication, and lineage) alongside my AI/ML and dashboard projects.

## Medallion Architecture

```mermaid
flowchart LR
    RAW["Messy Daily Order Events (Duplicates, Nulls, Bad Currencies)"] --> BRZ["Bronze Parquet (Partitioned by batch_date)"]
    BRZ --> CTR["Polars Data Contracts & Dedup"]
    CTR -- "Valid Rows (FX Normalized)" --> SLV["Silver Parquet (orders.parquet)"]
    CTR -- "Contract Failures" --> QRT["Quarantine Parquet (+ rejection_reason)"]
    SLV --> GLD["DuckDB Gold Marts (daily_revenue, category_performance)"]
    QRT --> DQ["Gold Data Quality Mart + Z-Score Anomaly Reporter"]
```

## Key Engineering Features

- **Idempotent Partition Backfills**: Re-running `lakehouse-run --start 2026-12-01 --days 7` overwrites only the targeted `batch_date` Parquet partitions—zero duplicate inflation across repeated runs.
- **Quarantine Instead of Silent Failure**: Records failing non-null, positive-amount, currency, status, or `order_id` uniqueness contracts are routed to `quarantine/batch_date=.../rejected.parquet` with an explicit `rejection_reason`.
- **Polars + DuckDB + Hive-Partitioned Parquet**: Uses Polars for high-speed vectorized transformation and DuckDB SQL over Hive-partitioned Parquet to materialize Gold marts and run ledger metrics.
- **Statistical & AI Anomaly Reporting**: Detects Z-score drops in daily net revenue or spikes in refund rate, summarizing root causes in offline or Gemini mode.

## Measured Pipeline Run (`uv run lakehouse-run --start 2026-12-01 --days 7`)

| Metric | Result |
|---|---|
| Daily Partitions Processed | **7 days** (`128` Bronze -> `107` Silver + `21` Quarantine/day) |
| Contract Pass Rate | **83.59%** |
| Gold Marts Materialized | `gold_daily_revenue` (7), `gold_category_performance` (30), `gold_data_quality_daily` (7) |
| Anomaly Detection (`2026-12-06`) | Caught revenue drop (`z = -2.34`, HIGH) & refund spike (`z = 2.43`, HIGH) |
| Automated Test Suite (`pytest`) | **5 / 5 passed** (incl. idempotency & Streamlit E2E) |

## Quickstart

```zsh
# 1. Install dependencies
uv sync

# 2. Run 7-day idempotent backfill & print anomaly report
uv run lakehouse-run --start 2026-12-01 --days 7

# 3. Launch FastAPI Lakehouse API
uv run uvicorn medallion_lakehouse_etl.api:app --reload

# 4. Or launch Streamlit Observability Console
uv run streamlit run app.py
```

## Quality Checks

```zsh
uv run ruff check .
uv run ruff format --check .
uv run pytest -q
```
