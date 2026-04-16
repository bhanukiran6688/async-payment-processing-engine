import asyncio

from app.core.queue_manager import QueueManager
from app.services.processor import PaymentProcessor
from app.services.stats import StatsService
from app.workers.worker import Worker


class WorkerManager:
    def __init__(
        self,
        worker_count: int,
        queue_manager: QueueManager,
        processor: PaymentProcessor,
        stats_service: StatsService,
    ) -> None:
        self._worker_count = worker_count
        self._queue_manager = queue_manager
        self._processor = processor
        self._stats_service = stats_service
        self._tasks: list[asyncio.Task[None]] = []

    # FEATURE: Concurrent worker pool, asyncio.create_task
    async def start(self, shutdown_event: asyncio.Event) -> None:
        for worker_id in range(1, self._worker_count + 1):
            worker = Worker(
                worker_id=worker_id,
                queue_manager=self._queue_manager,
                processor=self._processor,
                stats_service=self._stats_service,
            )
            task = asyncio.create_task(
                worker.run(shutdown_event),
                name=f"payment-worker-{worker_id}",
            )
            self._tasks.append(task)

    # FEATURE: Graceful shutdown, asyncio.gather, Task cancellation handling
    async def stop(self) -> None:
        if not self._tasks:
            return

        for task in self._tasks:
            task.cancel()

        results = await asyncio.gather(*self._tasks, return_exceptions=True)
        for result in results:
            if isinstance(result, Exception) and not isinstance(result, asyncio.CancelledError):
                raise result

        self._tasks.clear()

    async def wait_for_completion(self) -> None:
        if self._tasks:
            await asyncio.gather(*self._tasks)
            