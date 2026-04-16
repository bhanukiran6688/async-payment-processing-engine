from app.domain.events import PaymentEvent
from app.storage.repository import PaymentRepository


class DeadLetterService:
    def __init__(self, repository: PaymentRepository) -> None:
        self._repository = repository

    # FEATURE: Dead-letter queue, Async persistence
    async def route(self, event: PaymentEvent, reason: str) -> None:
        await self._repository.save_dead_letter(event=event, reason=reason)
        