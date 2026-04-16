import asyncio

from app.domain.events import ProcessingStats


class StatsService:
    # FEATURE: Async locks where appropriate
    def __init__(self) -> None:
        self._stats = ProcessingStats()
        self._lock = asyncio.Lock()

    # FEATURE: Async locks where appropriate
    async def increment_received(self) -> None:
        async with self._lock:
            self._stats.received += 1

    async def increment_queued(self) -> None:
        async with self._lock:
            self._stats.queued += 1

    async def increment_processed(self) -> None:
        async with self._lock:
            self._stats.processed += 1

    async def increment_retried(self) -> None:
        async with self._lock:
            self._stats.retried += 1

    async def increment_dead_lettered(self) -> None:
        async with self._lock:
            self._stats.dead_lettered += 1

    async def increment_duplicates(self) -> None:
        async with self._lock:
            self._stats.duplicates += 1

    async def increment_failed(self) -> None:
        async with self._lock:
            self._stats.failed += 1

    async def increment_timed_out(self) -> None:
        async with self._lock:
            self._stats.timed_out += 1

    async def snapshot(self) -> ProcessingStats:
        async with self._lock:
            return self._stats.model_copy(deep=True)
        