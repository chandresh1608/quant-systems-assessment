"""The central FIFO queue that every producer submits order actions through.

Each accepted request is wrapped in a :class:`QueuedOrder` that carries a FIFO
sequence number and an :class:`asyncio.Future`. The dispatcher completes the
future, which delivers the result to whichever producer is awaiting it.
"""

from __future__ import annotations

import asyncio
import itertools
from dataclasses import dataclass, field

from order_executor.models import ExecutionResult, OrderRequest


class QueueClosedError(RuntimeError):
    """Raised when a request is submitted after the queue was closed for shutdown."""


@dataclass(slots=True)
class QueuedOrder:
    """A request waiting for dispatch, plus the future its producer is awaiting."""

    request: OrderRequest
    future: asyncio.Future[ExecutionResult]
    sequence: int = field(default=-1)


class OrderQueue:
    """Bounded FIFO queue shared by every producer and drained by exactly one dispatcher.

    FIFO note: a request counts as *accepted* at the moment it enters the
    ``asyncio.Queue``. The sequence number is assigned right after that, with no
    ``await`` in between, so sequence order is exactly the order the dispatcher
    sees. Accepted requests are dispatched strictly in sequence order. (While the
    queue is full, producers blocked in :meth:`put` are not yet accepted, and
    asyncio makes only a best-effort attempt to wake them in arrival order.)
    """

    def __init__(self, maxsize: int = 10_000) -> None:
        self._queue: asyncio.Queue[QueuedOrder] = asyncio.Queue(maxsize=maxsize)
        self._sequence = itertools.count(1)
        self._closed = False

    @property
    def closed(self) -> bool:
        """True once :meth:`close` has been called."""
        return self._closed

    def qsize(self) -> int:
        """Number of requests waiting."""
        return self._queue.qsize()

    async def put(self, request: OrderRequest) -> QueuedOrder:
        """Enqueue ``request``. Waits while the queue is full (backpressure). Raises :class:`QueueClosedError` once closed."""
        if self._closed:
            raise QueueClosedError("order queue is closed")
        item = QueuedOrder(request, asyncio.get_running_loop().create_future())
        await self._queue.put(item)
        item.sequence = next(self._sequence)
        return item

    async def get(self) -> QueuedOrder:
        """Dequeue the oldest request (dispatcher only)."""
        return await self._queue.get()

    def get_nowait(self) -> QueuedOrder:
        """Dequeue without waiting. Raises :class:`asyncio.QueueEmpty` if the queue is empty."""
        return self._queue.get_nowait()

    def task_done(self) -> None:
        """Mark the last dequeued request as fully handled."""
        self._queue.task_done()

    async def join(self) -> None:
        """Wait until every enqueued request has been handled."""
        await self._queue.join()

    def close(self) -> None:
        """Stop accepting new requests. Requests already queued stay queued."""
        self._closed = True
