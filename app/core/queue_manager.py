import asyncio

from app.domain.events import PaymentEvent


class QueueManager:
    # FEATURE: Producer-consumer architecture, Bounded queue / backpressure
    def __init__(self, maxsize: int) -> None:
        self._queue: asyncio.Queue[PaymentEvent] = asyncio.Queue(maxsize=maxsize)
        self._accepting_events = True

    @property
    def queue(self) -> asyncio.Queue[PaymentEvent]:
        return self._queue

    def qsize(self) -> int:
        return self._queue.qsize()

    def is_accepting_events(self) -> bool:
        return self._accepting_events

    def stop_accepting(self) -> None:
        self._accepting_events = False

    # FEATURE: Producer-consumer architecture, Bounded queue / backpressure
    async def put(self, event: PaymentEvent) -> None:
        if not self._accepting_events:
            raise RuntimeError("queue manager is not accepting new events")

        # A bounded queue naturally applies backpressure here:
        # producers will wait when consumers fall behind.
        await self._queue.put(event)

    async def get(self) -> PaymentEvent:
        return await self._queue.get()

    def task_done(self) -> None:
        self._queue.task_done()

    # FEATURE: Graceful shutdown
    async def join(self) -> None:
        await self._queue.join()

    def is_full(self) -> bool:
        return self._queue.full()

    def is_empty(self) -> bool:
        return self._queue.empty()
    