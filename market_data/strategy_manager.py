"""Fan ticks out from the single feed connection to independent strategies.

Each registered strategy gets its own bounded :class:`asyncio.Queue` and its own
worker task. :meth:`StrategyManager.publish` is synchronous and never blocks: it
routes the tick to the matching queues with ``put_nowait``. A slow strategy
therefore only fills its own queue and never holds up the feed, the candle
aggregator or other strategies.

When a queue is full, its :class:`~market_data.config.OverflowPolicy` applies:

* ``DROP_OLDEST`` (default): evict the oldest queued tick and enqueue the new
  one. Strategies usually care most about the latest prices.
* ``DROP_NEWEST``: discard the incoming tick and keep the backlog unchanged.

Every drop is counted per strategy and logged, so data loss is never silent.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from abc import ABC, abstractmethod
from collections.abc import Iterable
from dataclasses import dataclass, field

from market_data.config import OverflowPolicy
from market_data.models import Tick

logger = logging.getLogger(__name__)


class Strategy(ABC):
    """Base class for tick consumers.

    ``instruments`` is the set of symbols the strategy subscribes to. ``None``
    subscribes to every instrument.
    """

    def __init__(self, name: str, instruments: Iterable[str] | None = None) -> None:
        if not name:
            raise ValueError("strategy name must not be empty")
        self.name = name
        self.instruments: frozenset[str] | None = None if instruments is None else frozenset(instruments)

    async def on_start(self) -> None:
        """Hook called once before the first tick is delivered."""

    @abstractmethod
    async def on_tick(self, tick: Tick) -> None:
        """Handle one tick. Exceptions are logged and counted, then the worker carries on."""

    async def on_stop(self) -> None:
        """Hook called once after the last tick has been delivered."""


@dataclass(slots=True)
class SubscriptionStats:
    """Delivery counters for one strategy."""

    delivered: int = 0
    processed: int = 0
    dropped: int = 0
    errors: int = 0


@dataclass(slots=True)
class _Subscription:
    strategy: Strategy
    queue: asyncio.Queue[Tick]
    overflow_policy: OverflowPolicy
    stats: SubscriptionStats = field(default_factory=SubscriptionStats)
    task: asyncio.Task[None] | None = None


class StrategyManager:
    """Routes each tick to the strategies subscribed to its instrument, without blocking."""

    def __init__(
        self,
        *,
        default_queue_size: int = 1_000,
        default_overflow_policy: OverflowPolicy = OverflowPolicy.DROP_OLDEST,
    ) -> None:
        if default_queue_size <= 0:
            raise ValueError("queue size must be positive")
        self._default_queue_size = default_queue_size
        self._default_policy = default_overflow_policy
        self._subscriptions: dict[str, _Subscription] = {}
        self._by_instrument: dict[str, list[_Subscription]] = {}
        self._wildcard: list[_Subscription] = []
        self._running = False

    def register(
        self,
        strategy: Strategy,
        *,
        queue_size: int | None = None,
        overflow_policy: OverflowPolicy | None = None,
    ) -> None:
        """Subscribe ``strategy``. Allowed before or after :meth:`start`; names must be unique."""
        if strategy.name in self._subscriptions:
            raise ValueError(f"strategy {strategy.name!r} is already registered")
        size = queue_size or self._default_queue_size
        sub = _Subscription(strategy, asyncio.Queue(maxsize=size), overflow_policy or self._default_policy)
        self._subscriptions[strategy.name] = sub
        if strategy.instruments is None:
            self._wildcard.append(sub)
        else:
            for instrument in strategy.instruments:
                self._by_instrument.setdefault(instrument, []).append(sub)
        if self._running:
            sub.task = asyncio.create_task(self._worker(sub), name=f"strategy:{strategy.name}")
        logger.info(
            "Registered strategy %s (instruments=%s, queue=%d, overflow=%s)",
            strategy.name,
            "ALL" if strategy.instruments is None else ",".join(sorted(strategy.instruments)),
            size,
            sub.overflow_policy.value,
        )

    def publish(self, tick: Tick) -> int:
        """Route ``tick`` to every matching strategy. Never blocks. Returns the number of queues it was put on."""
        targets = self._by_instrument.get(tick.instrument, ())
        delivered = 0
        for sub in (*targets, *self._wildcard):
            if self._offer(sub, tick):
                delivered += 1
        return delivered

    def _offer(self, sub: _Subscription, tick: Tick) -> bool:
        queue = sub.queue
        if queue.full():
            if sub.overflow_policy is OverflowPolicy.DROP_NEWEST:
                sub.stats.dropped += 1
                self._log_drop(sub)
                return False
            # DROP_OLDEST: take the oldest tick out of the queue so the new one fits.
            queue.get_nowait()
            queue.task_done()
            sub.stats.dropped += 1
            self._log_drop(sub)
        queue.put_nowait(tick)
        sub.stats.delivered += 1
        return True

    @staticmethod
    def _log_drop(sub: _Subscription) -> None:
        dropped = sub.stats.dropped
        # Log the first drop and then every 100th, so a stuck strategy cannot flood the log.
        if dropped == 1 or dropped % 100 == 0:
            logger.warning(
                "Strategy %s queue full (%d); %s - %d tick(s) dropped so far",
                sub.strategy.name,
                sub.queue.maxsize,
                sub.overflow_policy.value,
                dropped,
            )

    async def start(self) -> None:
        """Start one worker task per registered strategy."""
        if self._running:
            return
        self._running = True
        for sub in self._subscriptions.values():
            sub.task = asyncio.create_task(self._worker(sub), name=f"strategy:{sub.strategy.name}")

    async def stop(self, drain_timeout_s: float = 2.0) -> None:
        """Give the queues up to ``drain_timeout_s`` to empty, then cancel the workers and call ``on_stop``."""
        if not self._running:
            return
        self._running = False
        subs = list(self._subscriptions.values())
        if subs:
            try:
                await asyncio.wait_for(
                    asyncio.gather(*(sub.queue.join() for sub in subs)), timeout=drain_timeout_s
                )
            except TimeoutError:
                pending = {s.strategy.name: s.queue.qsize() for s in subs if s.queue.qsize()}
                logger.warning("Strategy drain timed out; undelivered ticks: %s", pending)
        for sub in subs:
            if sub.task is not None:
                sub.task.cancel()
        for sub in subs:
            if sub.task is not None:
                with contextlib.suppress(asyncio.CancelledError):
                    await sub.task
                sub.task = None
            try:
                await sub.strategy.on_stop()
            except Exception:
                logger.exception("Strategy %s on_stop failed", sub.strategy.name)

    def stats(self) -> dict[str, SubscriptionStats]:
        """Per-strategy counters, keyed by strategy name."""
        return {name: sub.stats for name, sub in self._subscriptions.items()}

    async def _worker(self, sub: _Subscription) -> None:
        strategy = sub.strategy
        try:
            await strategy.on_start()
        except Exception:
            logger.exception("Strategy %s on_start failed", strategy.name)
        while True:
            tick = await sub.queue.get()
            try:
                await strategy.on_tick(tick)
                sub.stats.processed += 1
            except Exception:
                sub.stats.errors += 1
                logger.exception("Strategy %s failed on %s", strategy.name, tick)
            finally:
                sub.queue.task_done()
