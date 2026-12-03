"""Trade order executor: many producers, one queue, one limiter, one dispatcher.

::

    producer A ─┐
    producer B ─┼─► validate ─► OrderQueue (FIFO) ─► dispatcher ─► rate_limiter.acquire() ─► exchange.submit()
    producer C ─┘                    ▲                    │
                                     └──── Future[ExecutionResult] resolved for the producer

Why one dispatcher? It is the only code that talks to the exchange, so:

* every action, whatever its type, goes through the same limiter (the limit is shared, not per action);
* dispatch order equals queue order, which is FIFO;
* the dispatcher awaits each exchange response before taking the next request,
  so actions reach the exchange in the order they were granted.

At 10 actions per second this sequential design is far from being the
bottleneck. With a high-latency gateway, the next step would be pipelined
sends (see the README's future improvements).

Failure handling: invalid requests are rejected *before* they are queued, so
they never use a rate-limit slot. Exchange errors and timeouts become
``FAILED`` results, and the dispatcher continues. If a producer cancels its
await, its request is skipped when it reaches the head of the queue.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from order_executor.config import ExecutorConfig
from order_executor.models import (
    ExecutionResult,
    ExecutionStatus,
    InvalidOrderError,
    OrderAction,
    OrderRequest,
)
from order_executor.order_queue import OrderQueue, QueueClosedError, QueuedOrder
from order_executor.rate_limiter import RateLimiterClosedError, SlidingWindowRateLimiter
from order_executor.simulated_exchange import ExchangeError, SimulatedExchange

logger = logging.getLogger(__name__)


class TradeOrderExecutor:
    """Accepts order actions from any number of concurrent producers and dispatches them within the rate limit."""

    def __init__(
        self,
        exchange: SimulatedExchange,
        rate_limiter: SlidingWindowRateLimiter,
        config: ExecutorConfig | None = None,
    ) -> None:
        self._config = config or ExecutorConfig()
        self._exchange = exchange
        self._limiter = rate_limiter
        self._queue = OrderQueue(self._config.queue_maxsize)
        self._dispatcher: asyncio.Task[None] | None = None
        self._stopped = False
        self.dispatched_count = 0
        self.skipped_cancelled = 0

    @property
    def rate_limiter(self) -> SlidingWindowRateLimiter:
        """The single rate limiter shared by every producer."""
        return self._limiter

    @property
    def exchange(self) -> SimulatedExchange:
        """The exchange that actions are sent to."""
        return self._exchange

    @property
    def running(self) -> bool:
        """True while the dispatcher task is alive."""
        return self._dispatcher is not None and not self._dispatcher.done()

    def queue_depth(self) -> int:
        """Requests accepted but not yet dispatched."""
        return self._queue.qsize()

    async def start(self) -> None:
        """Start the dispatcher task."""
        if self._stopped:
            raise RuntimeError("executor cannot be restarted after stop()")
        if self._dispatcher is None:
            self._dispatcher = asyncio.create_task(self._dispatch_loop(), name="order-dispatcher")
            logger.info(
                "Order executor started (limit=%d actions / %.3fs rolling window)",
                self._limiter.max_actions,
                self._limiter.window_s,
            )

    async def stop(self, *, drain: bool = True, timeout_s: float | None = None) -> None:
        """Shut down gracefully.

        Stops accepting new requests at once. With ``drain=True``, waits up to
        ``timeout_s`` (default: the configured drain timeout) for queued actions
        to be dispatched. Whatever is still queued afterwards is resolved as
        ``REJECTED`` so that no producer waits forever.
        """
        if self._stopped:
            return
        self._stopped = True
        self._queue.close()
        if drain and self.running:
            limit = self._config.shutdown_drain_timeout_s if timeout_s is None else timeout_s
            try:
                await asyncio.wait_for(self._queue.join(), timeout=limit)
            except TimeoutError:
                logger.warning("Drain timed out with %d action(s) still queued", self._queue.qsize())
        self._limiter.close()
        if self._dispatcher is not None:
            self._dispatcher.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._dispatcher
        self._reject_remaining("executor stopped before dispatch")
        await self._exchange.close()
        logger.info(
            "Order executor stopped: dispatched=%d, skipped(cancelled)=%d, limiter=%s",
            self.dispatched_count,
            self.skipped_cancelled,
            self._limiter.stats,
        )

    async def __aenter__(self) -> TradeOrderExecutor:
        await self.start()
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.stop()

    # Producer API

    async def submit(self, request: OrderRequest | Mapping[str, Any]) -> ExecutionResult:
        """Validate, enqueue and wait for the dispatch result. Safe to call from many tasks at once."""
        return await (await self.enqueue(request))

    async def enqueue(self, request: OrderRequest | Mapping[str, Any]) -> asyncio.Future[ExecutionResult]:
        """Validate and enqueue. Returns a future that resolves once the action has been dispatched.

        Invalid requests and requests made after shutdown get an already-resolved
        ``REJECTED`` result and never reach the queue or the limiter.
        """
        loop = asyncio.get_running_loop()
        try:
            order = request if isinstance(request, OrderRequest) else OrderRequest.from_dict(request)
            order.validate()
        except InvalidOrderError as exc:
            logger.warning("Rejected invalid request %r: %s", request, exc)
            return self._resolved(loop, ExecutionResult.rejected(self._as_request(request), f"invalid request: {exc}"))
        if self._dispatcher is None:
            raise RuntimeError("executor not started")
        try:
            item = await self._queue.put(order)
        except QueueClosedError:
            return self._resolved(loop, ExecutionResult.rejected(order, "executor is shutting down"))
        return item.future

    async def place(self, order_id: str, instrument: str, quantity: int, price: Decimal | float | int) -> ExecutionResult:
        """Submit a PLACE action."""
        return await self.submit(
            OrderRequest(OrderAction.PLACE, order_id, instrument, quantity, Decimal(str(price)))
        )

    async def modify(
        self,
        order_id: str,
        *,
        quantity: int | None = None,
        price: Decimal | float | int | None = None,
    ) -> ExecutionResult:
        """Submit a MODIFY action (new quantity and/or price)."""
        new_price = None if price is None else Decimal(str(price))
        return await self.submit(OrderRequest(OrderAction.MODIFY, order_id, None, quantity, new_price))

    async def cancel(self, order_id: str) -> ExecutionResult:
        """Submit a CANCEL action."""
        return await self.submit(OrderRequest(OrderAction.CANCEL, order_id))

    # Dispatcher

    async def _dispatch_loop(self) -> None:
        while True:
            item = await self._queue.get()
            try:
                await self._dispatch(item)
            except asyncio.CancelledError:
                self._resolve(item, ExecutionResult.rejected(item.request, "executor stopped", item.sequence))
                raise
            except Exception as exc:  # defensive: _dispatch already handles expected errors
                logger.exception("Unexpected dispatcher error for %s", item.request)
                self._resolve(item, self._failed(item, f"internal error: {exc}", None))
            finally:
                self._queue.task_done()

    async def _dispatch(self, item: QueuedOrder) -> None:
        if item.future.done():
            # The producer cancelled while waiting in the queue: don't spend a slot on it.
            self.skipped_cancelled += 1
            logger.info("Skipping cancelled request #%d %s", item.sequence, item.request.order_id)
            return
        try:
            dispatched_at = await self._limiter.acquire()
        except RateLimiterClosedError:
            self._resolve(item, ExecutionResult.rejected(item.request, "executor stopped", item.sequence))
            return
        if item.future.done():
            # The producer withdrew while we waited for a slot. Don't send it. The slot stays
            # counted as used, which can only make us more conservative, never exceed the limit.
            self.skipped_cancelled += 1
            logger.info("Skipping request #%d %s cancelled while awaiting a slot", item.sequence, item.request.order_id)
            return
        # Nothing is awaited between acquire() returning and the exchange recording dispatched_at,
        # so the recorded dispatch time is exactly the time the limiter granted.
        request = item.request
        try:
            response = await asyncio.wait_for(
                self._exchange.submit(request, dispatched_at), timeout=self._config.exchange_timeout_s
            )
        except TimeoutError:
            result = self._failed(item, "exchange timeout", dispatched_at)
        except ExchangeError as exc:
            result = self._failed(item, str(exc), dispatched_at)
        else:
            result = ExecutionResult(
                request=request,
                status=response.status,
                message=response.message,
                sequence=item.sequence,
                dispatched=True,
                dispatched_at_utc=response.dispatched_at_utc,
            )
        self.dispatched_count += 1
        logger.info(
            "#%04d %-6s %-12s -> %-9s (%s)",
            item.sequence,
            request.action.value,
            request.order_id,
            result.status.value,
            result.message,
        )
        self._resolve(item, result)

    def _failed(self, item: QueuedOrder, message: str, dispatched_at: float | None) -> ExecutionResult:
        logger.error("Dispatch of #%d %s %s failed: %s", item.sequence, item.request.action, item.request.order_id, message)
        return ExecutionResult(
            request=item.request,
            status=ExecutionStatus.FAILED,
            message=message,
            sequence=item.sequence,
            dispatched=dispatched_at is not None,
            dispatched_at_utc=None if dispatched_at is None else self._limiter.clock.utc_from_monotonic(dispatched_at),
        )

    def _reject_remaining(self, reason: str) -> None:
        while True:
            try:
                item = self._queue.get_nowait()
            except asyncio.QueueEmpty:
                return
            self._resolve(item, ExecutionResult.rejected(item.request, reason, item.sequence))
            self._queue.task_done()

    @staticmethod
    def _resolve(item: QueuedOrder, result: ExecutionResult) -> None:
        if not item.future.done():
            item.future.set_result(result)

    @staticmethod
    def _resolved(loop: asyncio.AbstractEventLoop, result: ExecutionResult) -> asyncio.Future[ExecutionResult]:
        future: asyncio.Future[ExecutionResult] = loop.create_future()
        future.set_result(result)
        return future

    @staticmethod
    def _as_request(request: OrderRequest | Mapping[str, Any]) -> OrderRequest:
        """Best-effort :class:`OrderRequest` for an invalid input, used only to label the rejection."""
        if isinstance(request, OrderRequest):
            return request
        try:
            action = OrderAction(str(request.get("action", "")).upper())
        except ValueError:
            action = OrderAction.PLACE
        return OrderRequest(action=action, order_id=str(request.get("order_id", "")))
