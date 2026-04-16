import asyncio

from app.core.queue_manager import QueueManager
from app.services.processor import PaymentProcessor
from app.services.stats import StatsService


class Worker:
    def __init__(
        self,
        worker_id: int,
        queue_manager: QueueManager,
        processor: PaymentProcessor,
        stats_service: StatsService,
    ) -> None:
        self._worker_id = worker_id
        self._queue_manager = queue_manager
        self._processor = processor
        self._stats_service = stats_service

    # FEATURE: Producer-consumer architecture, Task cancellation handling
    async def run(self, shutdown_event: asyncio.Event) -> None:
        try:
            while True:
                if shutdown_event.is_set() and self._queue_manager.is_empty():
                    break

                try:
                    event = await asyncio.wait_for(self._queue_manager.get(), timeout=0.5)
                except asyncio.TimeoutError:
                    continue

                try:
                    await self._processor.process(event)
                finally:
                    self._queue_manager.task_done()
        except asyncio.CancelledError:
            # Worker cancellation is expected during shutdown if the manager
            # decides in-flight waiting tasks should stop immediately.
            raise
        