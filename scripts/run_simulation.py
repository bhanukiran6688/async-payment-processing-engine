import asyncio
import logging

import aiosqlite

from app.core.queue_manager import QueueManager
from app.services.dead_letter import DeadLetterService
from app.services.idempotency import IdempotencyService
from app.services.processor import PaymentProcessor
from app.services.producer import EventProducer
from app.services.retry import RetryService
from app.services.simulator import EventSimulator
from app.services.stats import StatsService
from app.storage.repository import PaymentRepository
from app.utils.config import get_settings
from app.utils.database import initialize_database
from app.utils.logging import configure_logging
from app.workers.worker_manager import WorkerManager

logger = logging.getLogger(__name__)


# FEATURE: asyncio.TaskGroup, Concurrent worker pool, Graceful shutdown
async def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)

    db = await aiosqlite.connect(settings.database_url)
    db.row_factory = aiosqlite.Row
    await initialize_database(db)

    repository = PaymentRepository(db)
    queue_manager = QueueManager(maxsize=settings.queue_max_size)
    stats_service = StatsService()
    producer = EventProducer(queue_manager=queue_manager, stats_service=stats_service)
    dead_letter_service = DeadLetterService(repository)
    idempotency_service = IdempotencyService(repository)
    retry_service = RetryService(
        repository=repository,
        max_retries=settings.max_retries,
        base_delay_seconds=settings.retry_base_delay_seconds,
        max_delay_seconds=settings.retry_max_delay_seconds,
    )
    processor = PaymentProcessor(
        repository=repository,
        idempotency_service=idempotency_service,
        retry_service=retry_service,
        dead_letter_service=dead_letter_service,
        stats_service=stats_service,
        processing_timeout_seconds=settings.processing_timeout_seconds,
        max_concurrent_downstream_calls=settings.max_concurrent_downstream_calls,
    )
    simulator = EventSimulator(
        queue_manager=queue_manager,
        stats_service=stats_service,
    )
    worker_manager = WorkerManager(
        worker_count=settings.worker_count,
        queue_manager=queue_manager,
        processor=processor,
        stats_service=stats_service,
    )

    shutdown_event = asyncio.Event()

    try:
        await worker_manager.start(shutdown_event)

        async with asyncio.TaskGroup() as task_group:
            task_group.create_task(simulator.simulate_burst(total_events=100, duplicate_every=7))

        await queue_manager.join()

        stats = await stats_service.snapshot()
        logger.info("simulation completed", extra=stats.model_dump())

        # Demonstrate the explicit producer module too.
        sample_event = simulator._build_event(1000)
        await producer.publish(sample_event)
        await queue_manager.join()

    finally:
        queue_manager.stop_accepting()
        shutdown_event.set()
        await worker_manager.stop()
        await db.close()
        logger.info("simulation shutdown completed")


if __name__ == "__main__":
    asyncio.run(main())
    