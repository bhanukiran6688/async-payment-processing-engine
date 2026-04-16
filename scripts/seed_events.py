from __future__ import annotations

import argparse
import json
import random
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4


EVENT_TYPES = [
    "payment_initiated",
    "payment_authorized",
    "payment_captured",
    "payment_failed",
    "refund_requested",
    "refund_completed",
]

CURRENCIES = ["USD", "EUR", "GBP"]
SOURCES = ["api", "scheduler", "backfill", "partner_webhook"]


def build_event(index: int) -> dict:
    payment_id = f"pay-{index:05d}"
    event_type = random.choice(EVENT_TYPES)
    timestamp = datetime.now(UTC).isoformat()

    return {
        "payment_id": payment_id,
        "event_id": str(uuid4()),
        "event_type": event_type,
        "amount": round(random.uniform(10, 500), 2),
        "currency": random.choice(CURRENCIES),
        "customer_id": f"cust-{random.randint(1000, 9999)}",
        "status": "received",
        "retry_count": 0,
        "source": random.choice(SOURCES),
        "created_at": timestamp,
        "updated_at": timestamp,
        "idempotency_key": f"{payment_id}:{event_type}",
        "processing_attempt": 0,
        "failure_reason": None,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate sample payment events.")
    parser.add_argument(
        "--count",
        type=int,
        default=25,
        help="Number of events to generate.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("data/seed_events.json"),
        help="Output JSON file path.",
    )
    args = parser.parse_args()

    events = [build_event(index) for index in range(1, args.count + 1)]

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(events, indent=2), encoding="utf-8")

    print(f"Wrote {len(events)} events to {args.output}")


if __name__ == "__main__":
    main()
    