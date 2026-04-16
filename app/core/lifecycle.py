import asyncio
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.core.queue_manager import QueueManager
from app.services.dead_letter import DeadLetterService
from app.services.idempotency import IdempotencyService
from app.services.processor import PaymentProcessor
from app.services.retry import RetryService
from app.services.simulator import EventSimulator
from app.services.stats import StatsService
from app.storage.repository import PaymentRepository
from app.workers.worker_manager import WorkerManager

logger = logging.getLogger(__name__)


@asynccontextmanager
# FEATURE: Graceful shutdown, Concurrent worker pool
async def lifespan(app: FastAPI):
    settings = app.state.settings
    db = app.state.db

    repository = PaymentRepository(db)
    queue_manager = QueueManager(maxsize=settings.queue_max_size)
    stats_service = StatsService()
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

    app.state.repository = repository
    app.state.queue_manager = queue_manager
    app.state.stats_service = stats_service
    app.state.dead_letter_service = dead_letter_service
    app.state.idempotency_service = idempotency_service
    app.state.retry_service = retry_service
    app.state.processor = processor
    app.state.simulator = simulator
    app.state.worker_manager = worker_manager
    app.state.shutdown_event = asyncio.Event()

    logger.info("startup started")
    await worker_manager.start(app.state.shutdown_event)
    logger.info("startup completed")

    try:
        yield
    finally:
        logger.info("shutdown started")
        queue_manager.stop_accepting()
        app.state.shutdown_event.set()

        # Allow workers to drain queued work before cancellation.
        await queue_manager.join()
        await worker_manager.stop()

        logger.info("shutdown completed")
        