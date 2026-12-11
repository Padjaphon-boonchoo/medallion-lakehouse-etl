"""Deterministic daily e-commerce order batch generator with realistic data quality issues."""

from __future__ import annotations

import random
from datetime import UTC, date, datetime, timedelta
from typing import Any

CATEGORIES: tuple[str, ...] = ("Electronics", "Fashion", "Home", "Beauty", "Groceries")
REGIONS: tuple[str, ...] = ("Bangkok", "Central", "North", "Northeast", "South", "East")


def generate_raw_batch(
    batch_date: date,
    *,
    num_orders: int = 120,
    seed: int = 42,
    inject_anomaly: bool = False,
) -> list[dict[str, Any]]:
    """Generate a synthetic messy batch of e-commerce events for ``batch_date``.

    Includes realistic pipeline hazards: duplicate deliveries, null customer IDs,
    negative/zero amounts, lowercase/padded statuses, and unsupported currencies.
    """
    day_seed = seed + int(batch_date.strftime("%Y%m%d"))
    rng = random.Random(day_seed)
    base_ts = datetime(batch_date.year, batch_date.month, batch_date.day, 8, 0, tzinfo=UTC)

    records: list[dict[str, Any]] = []
    for idx in range(num_orders):
        order_id = f"ORD-{batch_date.strftime('%Y%m%d')}-{idx + 1:04d}"
        event_ts = (base_ts + timedelta(minutes=rng.randint(0, 780))).isoformat()
        customer_id: str | None = f"CUST-{rng.randint(1000, 1085)}"
        category = rng.choice(CATEGORIES)
        region = rng.choice(REGIONS)
        currency = "USD" if rng.random() < 0.12 else "THB"
        raw_amount = round(rng.uniform(250.0, 6800.0) if currency == "THB" else rng.uniform(12.0, 220.0), 2)

        if inject_anomaly:
            status = "REFUNDED" if rng.random() < 0.42 else "PAID"
            raw_amount = round(raw_amount * 0.45, 2)
        else:
            roll = rng.random()
            if roll < 0.78:
                status = "PAID"
            elif roll < 0.88:
                status = "PENDING"
            elif roll < 0.95:
                status = "REFUNDED"
            else:
                status = "CANCELLED"

        # Inject messy formatting & contract violations
        if idx % 29 == 0:
            customer_id = None  # missing customer_id
        elif idx % 31 == 0:
            raw_amount = -abs(raw_amount)  # negative amount
        elif idx % 37 == 0:
            currency = "EUR"  # unsupported currency
        elif idx % 41 == 0:
            status = "UNKNOWN_STATE"
        elif idx % 13 == 0:
            status = f" {status.lower()} "
            currency = currency.lower()

        record = {
            "order_id": order_id,
            "customer_id": customer_id,
            "category": category,
            "region": region,
            "amount": raw_amount,
            "currency": currency,
            "status": status,
            "event_ts": event_ts,
        }
        records.append(record)

        # Simulate at-least-once delivery duplicate with newer timestamp
        if idx % 17 == 0:
            dup = dict(record)
            dup["event_ts"] = (datetime.fromisoformat(event_ts) + timedelta(minutes=5)).isoformat()
            records.append(dup)

    return records
