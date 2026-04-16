from app.core.queue_manager import QueueManager
from app.domain.events import PaymentEvent
from app.services.stats import StatsService


class EventProducer:
    def __init__(
        self,
        queue_manager: QueueManager,
        stats_service: StatsService,
    ) -> None:
        self._queue_manager = queue_manager
        self._stats_service = stats_service

    # FEATURE: Producer-consumer architecture, Bounded queue / backpressure
    async def publish(self, event: PaymentEvent) -> None:
        await self._stats_service.increment_received()
        await self._queue_manager.put(event)
        await self._stats_service.increment_queued()
        