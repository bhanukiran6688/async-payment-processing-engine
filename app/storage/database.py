from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import aiosqlite

from app.utils.config import get_settings


class Database:
    def __init__(self) -> None:
        self.settings = get_settings()
        self.db_path = self.settings.database_url

    async def connect(self) -> aiosqlite.Connection:
        connection = await aiosqlite.connect(self.db_path)
        connection.row_factory = aiosqlite.Row
        await connection.execute("PRAGMA foreign_keys = ON;")
        await connection.execute("PRAGMA journal_mode = WAL;")
        return connection

    # FEATURE: Async persistence
    async def initialize(self) -> None:
        async with await self.connect() as db:
            await db.executescript(
                """
                CREATE TABLE IF NOT EXISTS payment_states (
                    payment_id TEXT PRIMARY KEY,
                    latest_event_id TEXT NOT NULL,
                    latest_event_type TEXT NOT NULL,
                    status TEXT NOT NULL,
                    amount REAL NOT NULL,
                    currency TEXT NOT NULL,
                    customer_id TEXT NOT NULL,
                    retry_count INTEGER NOT NULL DEFAULT 0,
                    failure_reason TEXT,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS processed_events (
                    event_id TEXT PRIMARY KEY,
                    payment_id TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    idempotency_key TEXT NOT NULL UNIQUE,
                    processed_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS retry_events (
                    event_id TEXT PRIMARY KEY,
                    payment_id TEXT NOT NULL,
                    retry_count INTEGER NOT NULL,
                    next_retry_at TEXT NOT NULL,
                    last_error TEXT,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS dead_letter_events (
                    event_id TEXT PRIMARY KEY,
                    payment_id TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    failure_reason TEXT NOT NULL,
                    routed_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS processing_history (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    event_id TEXT NOT NULL,
                    payment_id TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    status TEXT NOT NULL,
                    detail TEXT,
                    recorded_at TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_processed_events_payment_id
                ON processed_events(payment_id);

                CREATE INDEX IF NOT EXISTS idx_retry_events_next_retry_at
                ON retry_events(next_retry_at);

                CREATE INDEX IF NOT EXISTS idx_processing_history_payment_id
                ON processing_history(payment_id);

                CREATE INDEX IF NOT EXISTS idx_processing_history_event_id
                ON processing_history(event_id);
                """
            )
            await db.commit()

    async def is_event_processed(self, event_id: str, idempotency_key: str) -> bool:
        async with await self.connect() as db:
            cursor = await db.execute(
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

    async def mark_event_processed(
        self,
        *,
        event_id: str,
        payment_id: str,
        event_type: str,
        idempotency_key: str,
    ) -> None:
        processed_at = datetime.now(UTC).isoformat()

        async with await self.connect() as db:
            await db.execute(
                """
                INSERT INTO processed_events (
                    event_id,
                    payment_id,
                    event_type,
                    idempotency_key,
                    processed_at
                ) VALUES (?, ?, ?, ?, ?)
                """,
                (event_id, payment_id, event_type, idempotency_key, processed_at),
            )
            await db.commit()

    async def upsert_payment_state(
        self,
        *,
        payment_id: str,
        latest_event_id: str,
        latest_event_type: str,
        status: str,
        amount: float,
        currency: str,
        customer_id: str,
        retry_count: int,
        failure_reason: str | None,
    ) -> None:
        updated_at = datetime.now(UTC).isoformat()

        async with await self.connect() as db:
            await db.execute(
                """
                INSERT INTO payment_states (
                    payment_id,
                    latest_event_id,
                    latest_event_type,
                    status,
                    amount,
                    currency,
                    customer_id,
                    retry_count,
                    failure_reason,
                    updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(payment_id) DO UPDATE SET
                    latest_event_id = excluded.latest_event_id,
                    latest_event_type = excluded.latest_event_type,
                    status = excluded.status,
                    amount = excluded.amount,
                    currency = excluded.currency,
                    customer_id = excluded.customer_id,
                    retry_count = excluded.retry_count,
                    failure_reason = excluded.failure_reason,
                    updated_at = excluded.updated_at
                """,
                (
                    payment_id,
                    latest_event_id,
                    latest_event_type,
                    status,
                    amount,
                    currency,
                    customer_id,
                    retry_count,
                    failure_reason,
                    updated_at,
                ),
            )
            await db.commit()

    async def schedule_retry(
        self,
        *,
        event_id: str,
        payment_id: str,
        retry_count: int,
        next_retry_at: str,
        last_error: str | None,
    ) -> None:
        created_at = datetime.now(UTC).isoformat()

        async with await self.connect() as db:
            await db.execute(
                """
                INSERT INTO retry_events (
                    event_id,
                    payment_id,
                    retry_count,
                    next_retry_at,
                    last_error,
                    created_at
                ) VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(event_id) DO UPDATE SET
                    retry_count = excluded.retry_count,
                    next_retry_at = excluded.next_retry_at,
                    last_error = excluded.last_error
                """,
                (event_id, payment_id, retry_count, next_retry_at, last_error, created_at),
            )
            await db.commit()

    async def delete_retry(self, event_id: str) -> None:
        async with await self.connect() as db:
            await db.execute(
                "DELETE FROM retry_events WHERE event_id = ?",
                (event_id,),
            )
            await db.commit()

    async def add_dead_letter_event(
        self,
        *,
        event_id: str,
        payment_id: str,
        event_type: str,
        payload_json: str,
        failure_reason: str,
    ) -> None:
        routed_at = datetime.now(UTC).isoformat()

        async with await self.connect() as db:
            await db.execute(
                """
                INSERT OR REPLACE INTO dead_letter_events (
                    event_id,
                    payment_id,
                    event_type,
                    payload_json,
                    failure_reason,
                    routed_at
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                (event_id, payment_id, event_type, payload_json, failure_reason, routed_at),
            )
            await db.commit()

    async def add_processing_history(
        self,
        *,
        event_id: str,
        payment_id: str,
        event_type: str,
        status: str,
        detail: str | None = None,
    ) -> None:
        recorded_at = datetime.now(UTC).isoformat()

        async with await self.connect() as db:
            await db.execute(
                """
                INSERT INTO processing_history (
                    event_id,
                    payment_id,
                    event_type,
                    status,
                    detail,
                    recorded_at
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                (event_id, payment_id, event_type, status, detail, recorded_at),
            )
            await db.commit()

    async def get_payment_state(self, payment_id: str) -> dict[str, Any] | None:
        async with await self.connect() as db:
            cursor = await db.execute(
                """
                SELECT
                    payment_id,
                    latest_event_id,
                    latest_event_type,
                    status,
                    amount,
                    currency,
                    customer_id,
                    retry_count,
                    failure_reason,
                    updated_at
                FROM payment_states
                WHERE payment_id = ?
                """,
                (payment_id,),
            )
            row = await cursor.fetchone()
            await cursor.close()

            if row is None:
                return None

            return dict(row)

    async def get_processing_stats(self) -> dict[str, int]:
        async with await self.connect() as db:
            processed_cursor = await db.execute("SELECT COUNT(*) AS count FROM processed_events")
            retry_cursor = await db.execute("SELECT COUNT(*) AS count FROM retry_events")
            dead_letter_cursor = await db.execute("SELECT COUNT(*) AS count FROM dead_letter_events")
            history_cursor = await db.execute("SELECT COUNT(*) AS count FROM processing_history")

            processed_row = await processed_cursor.fetchone()
            retry_row = await retry_cursor.fetchone()
            dead_letter_row = await dead_letter_cursor.fetchone()
            history_row = await history_cursor.fetchone()

            await processed_cursor.close()
            await retry_cursor.close()
            await dead_letter_cursor.close()
            await history_cursor.close()

            return {
                "processed_events": int(processed_row["count"]),
                "retry_events": int(retry_row["count"]),
                "dead_letter_events": int(dead_letter_row["count"]),
                "processing_history_records": int(history_row["count"]),
            }


database = Database()
