import asyncio
import hashlib
import time

from app.domain.enums import EventSource, EventType, PaymentStatus
from app.domain.events import PaymentEvent
from app.services.dead_letter import DeadLetterService
from app.services.idempotency import IdempotencyService
from app.services.retry import (
    PermanentProcessingError,
    RetryService,
    RetryableProcessingError,
)
from app.services.stats import StatsService
from app.storage.repository import PaymentRepository


class PaymentProcessor:
    def __init__(
        self,
        repository: PaymentRepository,
        idempotency_service: IdempotencyService,
        retry_service: RetryService,
        dead_letter_service: DeadLetterService,
        stats_service: StatsService,
        processing_timeout_seconds: float,
        max_concurrent_downstream_calls: int,
    ) -> None:
        self._repository = repository
        self._idempotency_service = idempotency_service
        self._retry_service = retry_service
        self._dead_letter_service = dead_letter_service
        self._stats_service = stats_service
        self._processing_timeout_seconds = processing_timeout_seconds
        self._downstream_semaphore = asyncio.Semaphore(
            max_concurrent_downstream_calls
        )

    # FEATURE: Timeout handling, Idempotency protection, Async persistence
    async def process(self, event: PaymentEvent) -> bool:
        if await self._idempotency_service.is_duplicate(event):
            await self._stats_service.increment_duplicates()
            return False

        try:
            async with asyncio.timeout(self._processing_timeout_seconds):
                status = await self._process_event(event)
        except TimeoutError:
            event.failure_reason = "processing timed out"
            await self._stats_service.increment_timed_out()
            await self._handle_failure(event, RetryableProcessingError(event.failure_reason))
            return False
        except RetryableProcessingError as exc:
            event.failure_reason = str(exc)
            await self._handle_failure(event, exc)
            return False
        except PermanentProcessingError as exc:
            event.failure_reason = str(exc)
            await self._stats_service.increment_failed()
            await self._dead_letter_service.route(event, reason=str(exc))
            await self._stats_service.increment_dead_lettered()
            return False

        event.status = status
        await self._repository.upsert_payment(event, status=status)
        await self._repository.save_event(event)
        await self._idempotency_service.mark_processed(event)
        await self._stats_service.increment_processed()
        return True

    async def _handle_failure(
        self,
        event: PaymentEvent,
        exc: RetryableProcessingError,
    ) -> None:
        if self._retry_service.should_retry(event):
            await self._stats_service.increment_retried()
            retried_event = await self._retry_service.schedule_retry(event)
            await self._repository.save_event(retried_event)
            return

        await self._stats_service.increment_failed()
        await self._dead_letter_service.route(event, reason=str(exc))
        await self._stats_service.increment_dead_lettered()

    # FEATURE: Semaphore-based concurrency limiting, Failure simulation
    async def _process_event(self, event: PaymentEvent) -> PaymentStatus:
        async with self._downstream_semaphore:
            await self._simulate_downstream_call(event)
            return self._map_status(event.event_type)

    async def _simulate_downstream_call(self, event: PaymentEvent) -> None:
        failure_bucket = self._stable_bucket(event.payment_id, modulo=100)

        if event.source == EventSource.RETRY and failure_bucket < 20:
            await asyncio.sleep(0.1)
            return

        if failure_bucket < 8:
            raise PermanentProcessingError("permanent downstream validation failure")

        if failure_bucket < 25:
            raise RetryableProcessingError("transient downstream service failure")

        if failure_bucket < 35:
            await asyncio.sleep(self._processing_timeout_seconds + 0.5)
            return

        await asyncio.sleep(0.1)

        # FEATURE: Blocking boundary isolation
        await asyncio.to_thread(self._blocking_audit_step, event.payment_id)

    def _blocking_audit_step(self, payment_id: str) -> str:
        # This intentionally blocks so the project clearly demonstrates
        # why CPU or blocking work must be isolated from the event loop.
        time.sleep(0.02)
        return payment_id

    def _map_status(self, event_type: EventType) -> PaymentStatus:
        mapping = {
            EventType.PAYMENT_INITIATED: PaymentStatus.PENDING,
            EventType.PAYMENT_AUTHORIZED: PaymentStatus.AUTHORIZED,
            EventType.PAYMENT_CAPTURED: PaymentStatus.CAPTURED,
            EventType.PAYMENT_FAILED: PaymentStatus.FAILED,
            EventType.REFUND_REQUESTED: PaymentStatus.REFUND_PENDING,
            EventType.REFUND_COMPLETED: PaymentStatus.REFUNDED,
        }
        return mapping[event_type]

    def _stable_bucket(self, value: str, modulo: int) -> int:
        digest = hashlib.sha256(value.encode("utf-8")).hexdigest()
        return int(digest[:8], 16) % modulo
    