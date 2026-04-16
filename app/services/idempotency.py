from __future__ import annotations

import asyncio

from app.domain.events import PaymentEvent
from app.storage.repository import PaymentRepository


class IdempotencyService:
    # FEATURE: Idempotency protection
    def __init__(self, repository: PaymentRepository) -> None:
        self._repository = repository
        self._lock = asyncio.Lock()

    # FEATURE: Idempotency protection
    async def is_duplicate(self, event: PaymentEvent) -> bool:
        # The lock prevents two workers from checking and marking the same event
        # at nearly the same time inside one process.
        async with self._lock:
            return await self._repository.is_event_processed(
                event_id=event.event_id,
                idempotency_key=event.idempotency_key,
            )

    # FEATURE: Idempotency protection
    async def mark_processed(self, event: PaymentEvent) -> None:
        async with self._lock:
            await self._repository.mark_event_processed(
                event_id=event.event_id,
                idempotency_key=event.idempotency_key,
            )
            