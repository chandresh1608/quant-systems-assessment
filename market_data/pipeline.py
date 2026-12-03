"""Connects the market data components into one consumer pipeline.

Data flow::

    WebSocket feed ──► MarketDataClient ──► TickValidator
                                │
                         (validated Tick)
                                ▼
                       MarketDataPipeline._on_tick       (sync work only, never blocks)
                        │                    │
                        ▼                    ▼
               StrategyManager.publish   CandleAggregator.add
              (bounded queue/strategy)        │ completed candles
                        │                     ▼
              strategy worker tasks     candle queue ──► writer task ──► CandleCSVStorage
                                                                          (disk I/O in thread)

Shutdown order: stop the feed, then let strategies drain, then flush the
aggregator's open candles, then drain the writer queue, then close storage.
Every candle finalised before shutdown is on disk once :meth:`MarketDataPipeline.stop` returns.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Sequence
from datetime import UTC, datetime

from market_data.candle_aggregator import CandleAggregator, TickDisposition
from market_data.config import ConsumerConfig
from market_data.csv_storage import CandleCSVStorage
from market_data.models import Candle, Tick
from market_data.strategy_manager import Strategy, StrategyManager
from market_data.websocket_client import MarketDataClient

logger = logging.getLogger(__name__)

_STOP = None  # sentinel that tells the writer task to exit


class MarketDataPipeline:
    """Owns the client, strategy manager, aggregator and storage, and manages their lifecycle."""

    def __init__(
        self,
        config: ConsumerConfig,
        strategies: Sequence[Strategy] = (),
        *,
        storage: CandleCSVStorage | None = None,
        aggregator: CandleAggregator | None = None,
    ) -> None:
        self._config = config
        self.strategy_manager = StrategyManager(
            default_queue_size=config.strategy_queue_size,
            default_overflow_policy=config.overflow_policy,
        )
        for strategy in strategies:
            self.strategy_manager.register(strategy)
        self.aggregator = aggregator or CandleAggregator(config.candle_interval, config.allowed_lateness)
        self.storage = storage or CandleCSVStorage(config.candles_csv_path)
        self.client = MarketDataClient(config.url, self._on_tick, config=config)
        self._candle_queue: asyncio.Queue[list[Candle] | None] = asyncio.Queue()
        self._tasks: list[asyncio.Task[None]] = []
        self._running = False

    async def start(self) -> None:
        """Start storage, strategy workers, the candle writer, the idle finaliser and the feed client."""
        if self._running:
            raise RuntimeError("pipeline already started")
        await self.storage.start()
        await self.strategy_manager.start()
        self._tasks = [
            asyncio.create_task(self._candle_writer(), name="candle-writer"),
            asyncio.create_task(self.client.run(), name="feed-client"),
        ]
        if self._config.idle_finalise_grace is not None:
            self._tasks.append(asyncio.create_task(self._idle_finaliser(), name="idle-finaliser"))
        self._running = True
        logger.info("Market data pipeline started (feed=%s)", self._config.url)

    async def stop(self) -> None:
        """Shut down gracefully and flush every candle to disk. Calling it more than once is safe."""
        if not self._running:
            return
        self._running = False
        logger.info("Stopping market data pipeline...")
        writer, client_task, *others = self._tasks

        await self.client.stop()
        try:
            await client_task
        except asyncio.CancelledError:
            pass
        except Exception:
            logger.exception("Feed client terminated with an error")
        for task in others:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

        await self.strategy_manager.stop(self._config.strategy_drain_timeout_s)

        remaining = self.aggregator.flush()
        if remaining:
            logger.info("Flushing %d open candle(s) on shutdown", len(remaining))
            self._candle_queue.put_nowait(remaining)
        self._candle_queue.put_nowait(_STOP)
        await writer
        await self.storage.close()
        self._tasks = []
        logger.info(
            "Pipeline stopped | client=%s | aggregator=%s | candles written=%d",
            self.client.stats,
            self.aggregator.stats,
            self.storage.rows_written,
        )

    async def _on_tick(self, tick: Tick) -> None:
        """Hot path, run for every validated tick. Must stay non-blocking."""
        self.strategy_manager.publish(tick)
        result = self.aggregator.add(tick)
        if result.completed:
            self._enqueue_candles(result.completed)
        elif result.disposition is TickDisposition.DUPLICATE:
            logger.info("Duplicate tick ignored: %s @ %s", tick.instrument, tick.timestamp.isoformat())

    def _enqueue_candles(self, candles: list[Candle]) -> None:
        for candle in candles:
            logger.info(
                "Candle %s %s O=%s H=%s L=%s C=%s V=%d (ticks=%d)",
                candle.instrument,
                candle.start.strftime("%H:%M:%S"),
                candle.open,
                candle.high,
                candle.low,
                candle.close,
                candle.volume,
                candle.tick_count,
            )
        # Unbounded queue: candles arrive at most once per instrument per interval, so it stays tiny.
        self._candle_queue.put_nowait(candles)

    async def _candle_writer(self) -> None:
        while True:
            batch = await self._candle_queue.get()
            if batch is _STOP:
                return
            try:
                await self.storage.save(batch)
            except Exception:
                logger.exception("Persisting %d candle(s) failed", len(batch))

    async def _idle_finaliser(self) -> None:
        """Close candles of quiet instruments using the wall clock.

        A candle normally closes when a newer tick for the same instrument moves
        the watermark. If an instrument stops trading, this task closes its candle
        once ``now - allowed_lateness - grace`` passes the candle's end.
        """
        grace = self._config.idle_finalise_grace
        assert grace is not None
        while True:
            await asyncio.sleep(self._config.idle_check_interval_s)
            watermark = datetime.now(UTC) - self._config.allowed_lateness - grace
            completed = self.aggregator.finalise_until(watermark)
            if completed:
                self._enqueue_candles(completed)
