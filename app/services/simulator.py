import asyncio
from decimal import Decimal

from app.core.queue_manager import QueueManager
from app.domain.enums import EventSource, EventType
from app.domain.events import PaymentEvent, PaymentEventCreate
from app.services.stats import StatsService


class EventSimulator:
    def __init__(
        self,
        queue_manager: QueueManager,
        stats_service: StatsService,
    ) -> None:
        self._queue_manager = queue_manager
        self._stats_service = stats_service

    async def submit(self, event: PaymentEvent) -> None:
        await self._stats_service.increment_received()
        await self._queue_manager.put(event)
        await self._stats_service.increment_queued()

    # FEATURE: Backpressure simulation, Failure simulation, asyncio.gather
    async def simulate_burst(
        self,
        total_events: int,
        duplicate_every: int = 0,
    ) -> None:
        tasks = []
        for index in range(total_events):
            event = self._build_event(index=index)

            if duplicate_every > 0 and index > 0 and index % duplicate_every == 0:
                duplicate = event.model_copy(
                    update={"event_id": f"{event.event_id}-duplicate"}
                )
                tasks.append(asyncio.create_task(self.submit(duplicate)))

            tasks.append(asyncio.create_task(self.submit(event)))

        await asyncio.gather(*tasks)

    def _build_event(self, index: int) -> PaymentEvent:
        payment_id = f"payment-{index % 25:04d}"
        event_type = self._event_type_for_index(index)

        payload = PaymentEventCreate(
            payment_id=payment_id,
            event_type=event_type,
            amount=Decimal("100.00"),
            currency="usd",
            customer_id=f"customer-{index % 10:03d}",
            source=EventSource.SIMULATOR,
            idempotency_key=f"{payment_id}-{event_type.value}",
            metadata={
                "sequence": index,
                "simulated": True,
            },
        )
        return payload.to_event()

    def _event_type_for_index(self, index: int) -> EventType:
        cycle = [
            EventType.PAYMENT_INITIATED,
            EventType.PAYMENT_AUTHORIZED,
            EventType.PAYMENT_CAPTURED,
            EventType.PAYMENT_FAILED,
            EventType.REFUND_REQUESTED,
            EventType.REFUND_COMPLETED,
        ]
        return cycle[index % len(cycle)]
    