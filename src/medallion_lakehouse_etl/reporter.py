"""Statistical anomaly detection and optional Gemini executive data-quality reporting."""

from __future__ import annotations

import json
import logging
import math
from dataclasses import dataclass
from typing import Any

import duckdb
from google import genai
from google.genai import types

from medallion_lakehouse_etl.config import Settings

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class DetectedAnomaly:
    """Single detected anomaly in Gold daily revenue or data quality."""

    order_date: str
    metric: str
    value: float
    baseline_mean: float
    z_score: float
    severity: str


def leave_one_out_z(value: float, baseline: list[float]) -> tuple[float, float] | None:
    """Score ``value`` against a baseline that excludes it (leave-one-out).

    Using the population SD over all points *including* the candidate caps ``|z|`` at
    ``sqrt(n-1)`` (2.45 for n=7), so a single large anomaly can never look extreme.
    Excluding the point from its own baseline removes that cap. Returns ``(z, baseline_mean)``
    or ``None`` when the baseline is too small or has zero spread.
    """
    if len(baseline) < 2:
        return None
    mean = sum(baseline) / len(baseline)
    std = math.sqrt(sum((v - mean) ** 2 for v in baseline) / (len(baseline) - 1))
    if std == 0.0:
        return None
    return (value - mean) / std, mean


def detect_daily_anomalies(
    settings: Settings, *, z_threshold: float = 3.0, high_threshold: float = 5.0
) -> list[DetectedAnomaly]:
    """Detect anomalies in Gold daily revenue and refund rate with leave-one-out z-scores."""
    if not settings.warehouse_db.exists():
        return []

    conn = duckdb.connect(str(settings.warehouse_db), read_only=True)
    try:
        rows = conn.execute(
            """
            SELECT
                order_date,
                net_revenue_thb,
                ROUND(100.0 * refunded_orders / NULLIF(total_orders, 0), 2) AS refund_rate_pct
            FROM gold_daily_revenue
            ORDER BY order_date
            """
        ).fetchall()
    finally:
        conn.close()

    if len(rows) < 3:
        return []

    anomalies: list[DetectedAnomaly] = []
    for col_idx, metric_name in ((1, "net_revenue_thb"), (2, "refund_rate_pct")):
        values = [float(r[col_idx] or 0.0) for r in rows]
        for idx, (row, val) in enumerate(zip(rows, values, strict=True)):
            baseline = values[:idx] + values[idx + 1 :]
            scored = leave_one_out_z(val, baseline)
            if scored is None:
                continue
            z, mean = scored
            if abs(z) >= z_threshold:
                severity = "HIGH" if abs(z) >= high_threshold else "MEDIUM"
                anomalies.append(
                    DetectedAnomaly(
                        order_date=str(row[0]),
                        metric=metric_name,
                        value=round(val, 2),
                        baseline_mean=round(mean, 2),
                        z_score=round(z, 2),
                        severity=severity,
                    )
                )
    return anomalies


def generate_quality_report(settings: Settings) -> dict[str, Any]:
    """Generate structured anomaly & data-quality report (Gemini optional, offline fallback)."""
    anomalies = detect_daily_anomalies(settings)
    if not settings.warehouse_db.exists():
        return {"mode": "offline", "anomalies": [], "summary": "Warehouse not initialized yet."}

    conn = duckdb.connect(str(settings.warehouse_db), read_only=True)
    try:
        dq_rows = conn.execute("SELECT * FROM gold_data_quality_daily ORDER BY batch_date").fetchall()
        dq_cols = [d[0] for d in conn.description]
        dq_summary = [dict(zip(dq_cols, r, strict=True)) for r in dq_rows]
    finally:
        conn.close()

    anomaly_dicts = [
        {
            "order_date": a.order_date,
            "metric": a.metric,
            "value": a.value,
            "baseline_mean": a.baseline_mean,
            "z_score": a.z_score,
            "severity": a.severity,
        }
        for a in anomalies
    ]

    if settings.gemini_api_key:
        try:
            client = genai.Client(api_key=settings.gemini_api_key)
            prompt = (
                "Summarize the following Medallion Lakehouse daily data quality & revenue anomalies "
                "in 3 concise bullet points for a Data Engineering Lead:\n"
                f"Quality: {json.dumps(dq_summary)}\n"
                f"Anomalies: {json.dumps(anomaly_dicts)}"
            )
            resp = client.models.generate_content(
                model=settings.gemini_model,
                contents=prompt,
                config=types.GenerateContentConfig(temperature=0.1),
            )
            text = (resp.text or "").strip()
            if text:
                return {"mode": "gemini", "anomalies": anomaly_dicts, "dq_daily": dq_summary, "summary": text}
        except Exception:
            logger.warning("Gemini summary failed; falling back to offline report.", exc_info=True)

    if not anomaly_dicts:
        summary = (
            f"Processed {len(dq_summary)} batch partition(s) with no statistical anomalies above Z-score threshold."
        )
    else:
        top = anomaly_dicts[0]
        summary = (
            f"Detected {len(anomaly_dicts)} statistical anomaly(s) across {len(dq_summary)} batch(es). "
            f"Top alert on {top['order_date']}: {top['metric']}={top['value']} "
            f"(baseline={top['baseline_mean']}, z={top['z_score']}, severity={top['severity']})."
        )

    return {"mode": "offline", "anomalies": anomaly_dicts, "dq_daily": dq_summary, "summary": summary}
