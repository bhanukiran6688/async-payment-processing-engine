from __future__ import annotations

import argparse
import asyncio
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


def build_event(batch_number: int, item_number: int) -> dict:
    payment_id = f"burst-pay-{batch_number:03d}-{item_number:03d}"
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


def add_duplicates(events: list[dict], duplicate_ratio: float) -> list[dict]:
    if not events or duplicate_ratio <= 0:
        return events

    duplicate_count = max(1, int(len(events) * duplicate_ratio))
    duplicates = random.sample(events, k=min(duplicate_count, len(events)))

    duplicated_events: list[dict] = []
    for event in duplicates:
        copied = dict(event)
        copied["event_id"] = str(uuid4())
        duplicated_events.append(copied)

    combined = events + duplicated_events
    random.shuffle(combined)
    return combined


# FEATURE: Producer-consumer architecture, Bounded queue / backpressure, Failure simulation
async def producer(
    queue: asyncio.Queue[dict],
    batch_size: int,
    batch_number: int,
    duplicate_ratio: float,
) -> None:
    events = [build_event(batch_number, item_number) for item_number in range(1, batch_size + 1)]
    events = add_duplicates(events, duplicate_ratio=duplicate_ratio)

    for event in events:
        if queue.full():
            print(
                f"[producer] queue is full before enqueue; applying backpressure "
                f"(batch={batch_number}, payment_id={event['payment_id']})"
            )

        await queue.put(event)
        print(
            f"[producer] queued event_id={event['event_id']} "
            f"payment_id={event['payment_id']} type={event['event_type']}"
        )


# FEATURE: Concurrent worker pool, Task cancellation handling
async def consumer(queue: asyncio.Queue[dict], output_path: Path, worker_name: str) -> None:
    while True:
        try:
            event = await queue.get()

            existing: list[dict] = []
            if output_path.exists():
                existing = json.loads(output_path.read_text(encoding="utf-8"))

            existing.append(
                {
                    "worker": worker_name,
                    "received_at": datetime.now(UTC).isoformat(),
                    "event": event,
                }
            )
            output_path.write_text(json.dumps(existing, indent=2), encoding="utf-8")

            print(
                f"[{worker_name}] processed event_id={event['event_id']} "
                f"payment_id={event['payment_id']}"
            )
            await asyncio.sleep(random.uniform(0.01, 0.08))
            queue.task_done()
        except asyncio.CancelledError:
            # This explicit cancellation path makes shutdown behavior easier to understand later.
            raise


async def main_async(
    batches: int,
    batch_size: int,
    interval_ms: int,
    duplicate_ratio: float,
    queue_maxsize: int,
    output: Path,
) -> None:
    queue: asyncio.Queue[dict] = asyncio.Queue(maxsize=queue_maxsize)
    output.parent.mkdir(parents=True, exist_ok=True)
    if not output.exists():
        output.write_text("[]", encoding="utf-8")

    workers = [
        asyncio.create_task(consumer(queue, output, worker_name=f"burst-worker-{index}"))
        for index in range(1, 3)
    ]

    try:
        for batch_number in range(1, batches + 1):
            await producer(
                queue=queue,
                batch_size=batch_size,
                batch_number=batch_number,
                duplicate_ratio=duplicate_ratio,
            )
            await asyncio.sleep(interval_ms / 1000)

        await queue.join()
    finally:
        for worker in workers:
            worker.cancel()

        results = await asyncio.gather(*workers, return_exceptions=True)
        for result in results:
            if isinstance(result, Exception) and not isinstance(result, asyncio.CancelledError):
                print(f"[shutdown] worker ended with error: {result}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Simulate burst event traffic.")
    parser.add_argument("--batches", type=int, default=3)
    parser.add_argument("--batch-size", type=int, default=25)
    parser.add_argument("--interval-ms", type=int, default=50)
    parser.add_argument("--duplicate-ratio", type=float, default=0.10)
    parser.add_argument("--queue-maxsize", type=int, default=10)
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("data/burst_events.json"),
        help="Where processed burst events are written.",
    )
    args = parser.parse_args()

    asyncio.run(
        main_async(
            batches=args.batches,
            batch_size=args.batch_size,
            interval_ms=args.interval_ms,
            duplicate_ratio=args.duplicate_ratio,
            queue_maxsize=args.queue_maxsize,
            output=args.output,
        )
    )


if __name__ == "__main__":
    main()
    