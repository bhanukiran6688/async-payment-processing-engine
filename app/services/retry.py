import asyncio
import random

from app.domain.events import PaymentEvent
from app.storage.repository import PaymentRepository


class RetryableProcessingError(Exception):
    pass


class PermanentProcessingError(Exception):
    pass


class RetryService:
    # FEATURE: Retry with exponential backoff
    def __init__(
        self,
        repository: PaymentRepository,
        max_retries: int,
        base_delay_seconds: float,
        max_delay_seconds: float,
        jitter_ratio: float = 0.1,
    ) -> None:
        self._repository = repository
        self._max_retries = max_retries
        self._base_delay_seconds = base_delay_seconds
        self._max_delay_seconds = max_delay_seconds
        self._jitter_ratio = jitter_ratio

    def should_retry(self, event: PaymentEvent) -> bool:
        return event.retry_count < self._max_retries

    # FEATURE: Retry with exponential backoff
    def next_delay_seconds(self, retry_count: int) -> float:
        base_delay = self._base_delay_seconds * (2 ** retry_count)
        capped_delay = min(base_delay, self._max_delay_seconds)
        jitter = capped_delay * self._jitter_ratio
        return max(0.0, capped_delay + random.uniform(-jitter, jitter))

    # FEATURE: Retry with exponential backoff
    async def schedule_retry(self, event: PaymentEvent) -> PaymentEvent:
        next_retry_count = event.retry_count + 1
        delay = self.next_delay_seconds(event.retry_count)

        await asyncio.sleep(delay)

        retried_event = event.model_copy(
            update={
                "retry_count": next_retry_count,
                "processing_attempt": event.processing_attempt + 1,
                "source": "retry",
            }
        )

        await self._repository.save_event(retried_event)
        return retried_event
    