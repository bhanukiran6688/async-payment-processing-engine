from __future__ import annotations

import json
from datetime import UTC, datetime
from decimal import Decimal

import aiosqlite

from app.domain.enums import EventType, PaymentStatus
from app.domain.events import (
    DeadLetterRecord,
    EventHistoryRecord,
    PaymentEvent,
    PaymentRecord,
)


class PaymentRepository:
    # FEATURE: Async persistence
    def __init__(self, db: aiosqlite.Connection) -> None:
        self._db = db

    async def save_event(self, event: PaymentEvent) -> None:
        await self._db.execute(
            """
            INSERT INTO event_history (
                event_id,
                payment_id,
                event_type,
                amount,
                currency,
                customer_id,
                status,
                retry_count,
                source,
                created_at,
                updated_at,
                idempotency_key,
                processing_attempt,
                failure_reason,
                metadata
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                event.event_id,
                event.payment_id,
                event.event_type,
                str(event.amount),
                event.currency,
                event.customer_id,
                event.status,
                event.retry_count,
                event.source,
                event.created_at.isoformat(),
                event.updated_at.isoformat(),
                event.idempotency_key,
                event.processing_attempt,
                event.failure_reason,
                json.dumps(event.metadata),
            ),
        )
        await self._db.commit()

    async def upsert_payment(self, event: PaymentEvent, status: PaymentStatus) -> None:
        now = datetime.now(UTC).isoformat()
        await self._db.execute(
            """
            INSERT INTO payments (
                payment_id,
                customer_id,
                amount,
                currency,
                status,
                created_at,
                updated_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(payment_id) DO UPDATE SET
                customer_id = excluded.customer_id,
                amount = excluded.amount,
                currency = excluded.currency,
                status = excluded.status,
                updated_at = excluded.updated_at
            """,
            (
                event.payment_id,
                event.customer_id,
                str(event.amount),
                event.currency,
                status,
                event.created_at.isoformat(),
                now,
            ),
        )
        await self._db.commit()

    async def get_payment(self, payment_id: str) -> PaymentRecord | None:
        cursor = await self._db.execute(
            """
            SELECT payment_id, customer_id, amount, currency, status, created_at, updated_at
            FROM payments
            WHERE payment_id = ?
            """,
            (payment_id,),
        )
        row = await cursor.fetchone()
        await cursor.close()

        if row is None:
            return None

        return PaymentRecord(
            payment_id=row[0],
            customer_id=row[1],
            amount=Decimal(row[2]),
            currency=row[3],
            status=PaymentStatus(row[4]),
            created_at=datetime.fromisoformat(row[5]),
            updated_at=datetime.fromisoformat(row[6]),
        )

    async def get_event_history(self, payment_id: str) -> list[EventHistoryRecord]:
        cursor = await self._db.execute(
            """
            SELECT
                event_id,
                payment_id,
                event_type,
                status,
                retry_count,
                processing_attempt,
                source,
                idempotency_key,
                failure_reason,
                created_at,
                updated_at
            FROM event_history
            WHERE payment_id = ?
            ORDER BY created_at ASC
            """,
            (payment_id,),
        )
        rows = await cursor.fetchall()
        await cursor.close()

        return [
            EventHistoryRecord(
                event_id=row[0],
                payment_id=row[1],
                event_type=EventType(row[2]),
                status=PaymentStatus(row[3]),
                retry_count=row[4],
                processing_attempt=row[5],
                source=row[6],
                idempotency_key=row[7],
                failure_reason=row[8],
                created_at=datetime.fromisoformat(row[9]),
                updated_at=datetime.fromisoformat(row[10]),
            )
            for row in rows
        ]

    async def mark_event_processed(self, event_id: str, idempotency_key: str) -> None:
        await self._db.execute(
            """
            INSERT INTO processed_events (
                event_id,
                idempotency_key,
                processed_at
            )
            VALUES (?, ?, ?)
            """,
            (
                event_id,
                idempotency_key,
                datetime.now(UTC).isoformat(),
            ),
        )
        await self._db.commit()

    async def is_event_processed(
        self,
        event_id: str,
        idempotency_key: str,
    ) -> bool:
        cursor = await self._db.execute(
            """
            SELECT 1
            FROM processed_events
            WHERE event_id = ? OR idempotency_key = ?
            LIMIT 1
            """,
            (event_id, idempotency_key),
        )
        row = await cursor.fetchone()
        await cursor.close()
        return row is not None

    async def save_dead_letter(
        self,
        event: PaymentEvent,
        reason: str,
    ) -> None:
        await self._db.execute(
            """
            INSERT INTO dead_letter_events (
                event_id,
                payment_id,
                event_type,
                payload,
                reason,
                failed_at
            )
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                event.event_id,
                event.payment_id,
                event.event_type,
                json.dumps(event.model_dump(mode="json")),
                reason,
                datetime.now(UTC).isoformat(),
            ),
        )
        await self._db.commit()

    async def get_dead_letters(self) -> list[DeadLetterRecord]:
        cursor = await self._db.execute(
            """
            SELECT event_id, payment_id, event_type, reason, payload, failed_at
            FROM dead_letter_events
            ORDER BY failed_at DESC
            """,
        )
        rows = await cursor.fetchall()
        await cursor.close()

        return [
            DeadLetterRecord(
                event_id=row[0],
                payment_id=row[1],
                event_type=EventType(row[2]),
                reason=row[3],
                payload=json.loads(row[4]),
                failed_at=datetime.fromisoformat(row[5]),
            )
            for row in rows
        ]
    