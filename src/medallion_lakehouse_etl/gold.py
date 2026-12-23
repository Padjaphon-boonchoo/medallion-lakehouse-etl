"""Gold layer: DuckDB SQL analytical marts materialized to Parquet and DuckDB tables."""

from __future__ import annotations

from dataclasses import dataclass

import duckdb

from medallion_lakehouse_etl.config import Settings


@dataclass(frozen=True)
class GoldMaterializationResult:
    """Row counts for materialized Gold marts."""

    daily_revenue_rows: int
    category_performance_rows: int
    data_quality_rows: int


def materialize_gold_marts(settings: Settings) -> GoldMaterializationResult:
    """Build Gold analytical marts from Silver & Quarantine Parquet partitions via DuckDB."""
    settings.gold_dir.mkdir(parents=True, exist_ok=True)
    silver_glob = str(settings.silver_dir / "**" / "*.parquet")
    quarantine_glob = str(settings.quarantine_dir / "**" / "*.parquet")

    conn = duckdb.connect(str(settings.warehouse_db))
    try:
        conn.execute(
            f"""
            CREATE OR REPLACE TABLE silver_orders AS
            SELECT * FROM read_parquet('{silver_glob}', hive_partitioning=true);
            """
        )
        # Contracts dedupe within one batch; the same order_id can still be re-delivered in a
        # later batch_date partition. Gold business marts read this cross-partition view where
        # the latest event (then latest batch) wins, so re-deliveries are never double-counted.
        conn.execute(
            """
            CREATE OR REPLACE TABLE silver_orders_current AS
            SELECT * EXCLUDE (_dedup_rank)
            FROM (
                SELECT
                    *,
                    ROW_NUMBER() OVER (
                        PARTITION BY order_id
                        ORDER BY event_ts DESC, _batch_date DESC
                    ) AS _dedup_rank
                FROM silver_orders
            )
            WHERE _dedup_rank = 1;
            """
        )
        conn.execute(
            f"""
            CREATE OR REPLACE TABLE quarantine_orders AS
            SELECT * FROM read_parquet('{quarantine_glob}', hive_partitioning=true);
            """
        )

        conn.execute(
            """
            CREATE OR REPLACE TABLE gold_daily_revenue AS
            SELECT
                order_date,
                COUNT(*) AS total_orders,
                SUM(CASE WHEN status = 'PAID' THEN 1 ELSE 0 END) AS paid_orders,
                SUM(CASE WHEN status = 'REFUNDED' THEN 1 ELSE 0 END) AS refunded_orders,
                ROUND(SUM(CASE WHEN status = 'PAID' THEN amount_thb ELSE 0.0 END), 2) AS gross_revenue_thb,
                ROUND(SUM(CASE WHEN status = 'REFUNDED' THEN amount_thb ELSE 0.0 END), 2) AS refunded_amount_thb,
                ROUND(
                    SUM(CASE WHEN status = 'PAID' THEN amount_thb ELSE 0.0 END)
                    - SUM(CASE WHEN status = 'REFUNDED' THEN amount_thb ELSE 0.0 END),
                    2
                ) AS net_revenue_thb,
                ROUND(AVG(CASE WHEN status = 'PAID' THEN amount_thb END), 2) AS avg_order_value_thb
            FROM silver_orders_current
            GROUP BY order_date
            ORDER BY order_date;
            """
        )

        conn.execute(
            """
            CREATE OR REPLACE TABLE gold_category_performance AS
            SELECT
                category,
                region,
                COUNT(*) AS total_orders,
                SUM(CASE WHEN status = 'PAID' THEN 1 ELSE 0 END) AS paid_orders,
                ROUND(
                    SUM(CASE WHEN status = 'PAID' THEN amount_thb ELSE 0.0 END)
                    - SUM(CASE WHEN status = 'REFUNDED' THEN amount_thb ELSE 0.0 END),
                    2
                ) AS net_revenue_thb,
                ROUND(
                    100.0 * SUM(CASE WHEN status = 'REFUNDED' THEN 1 ELSE 0 END) / COUNT(*),
                    2
                ) AS refund_rate_pct
            FROM silver_orders_current
            GROUP BY category, region
            ORDER BY net_revenue_thb DESC;
            """
        )

        conn.execute(
            """
            CREATE OR REPLACE TABLE gold_data_quality_daily AS
            WITH silver_counts AS (
                SELECT _batch_date AS batch_date, COUNT(*) AS silver_rows
                FROM silver_orders
                GROUP BY _batch_date
            ),
            quarantine_counts AS (
                SELECT _batch_date AS batch_date, COUNT(*) AS quarantined_rows
                FROM quarantine_orders
                GROUP BY _batch_date
            )
            SELECT
                s.batch_date,
                s.silver_rows + COALESCE(q.quarantined_rows, 0) AS total_bronze_rows,
                s.silver_rows,
                COALESCE(q.quarantined_rows, 0) AS quarantined_rows,
                ROUND(
                    100.0 * s.silver_rows / NULLIF(s.silver_rows + COALESCE(q.quarantined_rows, 0), 0),
                    2
                ) AS pass_rate_pct
            FROM silver_counts s
            LEFT JOIN quarantine_counts q ON s.batch_date = q.batch_date
            ORDER BY s.batch_date;
            """
        )

        for mart in ("gold_daily_revenue", "gold_category_performance", "gold_data_quality_daily"):
            out_parquet = settings.gold_dir / f"{mart}.parquet"
            conn.execute(f"COPY {mart} TO '{out_parquet}' (FORMAT PARQUET);")

        daily_rows = conn.execute("SELECT COUNT(*) FROM gold_daily_revenue").fetchone()[0]
        cat_rows = conn.execute("SELECT COUNT(*) FROM gold_category_performance").fetchone()[0]
        dq_rows = conn.execute("SELECT COUNT(*) FROM gold_data_quality_daily").fetchone()[0]
    finally:
        conn.close()

    return GoldMaterializationResult(
        daily_revenue_rows=int(daily_rows),
        category_performance_rows=int(cat_rows),
        data_quality_rows=int(dq_rows),
    )
