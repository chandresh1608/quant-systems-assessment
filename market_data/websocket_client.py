"""Resilient WebSocket client for the market data feed.

One :class:`MarketDataClient` holds the single upstream connection. Each
validated tick is passed to one async handler, normally the pipeline, which
fans it out to strategies and to the candle aggregator. This way every
strategy shares the connection instead of opening its own.

Reconnection uses exponential backoff with jitter. The attempt counter resets
after every successful connection, so a feed that drops now and then always
reconnects quickly.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import random
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed, InvalidHandshake, InvalidURI

from market_data.config import ConsumerConfig, ReconnectConfig
from market_data.models import Tick
from market_data.tick_validator import TickValidationError, TickValidator

logger = logging.getLogger(__name__)

TickHandler = Callable[[Tick], Awaitable[None]]


class BackoffPolicy:
    """Exponential backoff with bounded jitter: ``min(max, initial * multiplier**attempt) * (1 ± jitter)``."""

    def __init__(self, config: ReconnectConfig, rng: random.Random | None = None) -> None:
        if config.initial_delay_s <= 0 or config.max_delay_s < config.initial_delay_s:
            raise ValueError("require 0 < initial_delay_s <= max_delay_s")
        if config.multiplier < 1:
            raise ValueError("multiplier must be >= 1")
        if not 0 <= config.jitter_ratio < 1:
            raise ValueError("jitter_ratio must be in [0, 1)")
        self._config = config
        self._rng = rng or random.Random()

    def delay(self, attempt: int) -> float:
        """Delay in seconds before reconnect attempt ``attempt`` (0-based)."""
        cfg = self._config
        base = min(cfg.max_delay_s, cfg.initial_delay_s * cfg.multiplier ** max(attempt, 0))
        jitter = self._rng.uniform(-cfg.jitter_ratio, cfg.jitter_ratio)
        return max(0.0, base * (1.0 + jitter))


@dataclass(slots=True)
class ClientStats:
    """Counters exposed for monitoring and tests."""

    connections: int = 0
    disconnections: int = 0
    messages_received: int = 0
    ticks_accepted: int = 0
    messages_rejected: int = 0
    handler_errors: int = 0


class MarketDataClient:
    """Maintains the single upstream WebSocket connection and passes validated ticks to ``on_tick``.

    ``on_tick`` runs on the receive path, so it must be quick and must not block.
    The pipeline's handler only does in-memory work and ``put_nowait`` calls.
    """

    def __init__(
        self,
        url: str,
        on_tick: TickHandler,
        *,
        config: ConsumerConfig | None = None,
        validator: TickValidator | None = None,
        backoff: BackoffPolicy | None = None,
    ) -> None:
        self._url = url
        self._on_tick = on_tick
        self._config = config or ConsumerConfig(url=url)
        self._validator = validator or TickValidator()
        self._backoff = backoff or BackoffPolicy(self._config.reconnect)
        self._stopping = asyncio.Event()
        self._connection: ClientConnection | None = None
        self._connect_task: asyncio.Future[ClientConnection] | None = None
        self.connected = asyncio.Event()
        """Set while a connection is open. Tests and health checks can wait on it."""
        self.stats = ClientStats()

    @property
    def is_stopping(self) -> bool:
        """True once :meth:`stop` has been called."""
        return self._stopping.is_set()

    async def run(self) -> None:
        """Connect, consume and reconnect until :meth:`stop` is called or retries are used up."""
        attempt = 0
        max_attempts = self._config.reconnect.max_attempts
        while not self._stopping.is_set():
            try:
                connection = await self._open()
                async with connection:
                    if self._stopping.is_set():
                        continue  # stop() arrived just as the handshake finished: close and leave
                    self._connection = connection
                    self.stats.connections += 1
                    attempt = 0
                    self.connected.set()
                    logger.info("Connected to %s", self._url)
                    await self._consume(connection)
                    if not self._stopping.is_set():
                        logger.warning("Feed closed the connection (code=%s)", connection.close_code)
            except asyncio.CancelledError:
                task = asyncio.current_task()
                if task is not None and task.cancelling():
                    raise  # run() itself was cancelled
                # Otherwise stop() cancelled a connection attempt that was in progress; leave quietly.
            except InvalidURI:
                logger.error("Invalid feed URL %r; not retrying", self._url)
                raise
            except (OSError, TimeoutError, InvalidHandshake, ConnectionClosed) as exc:
                if not self._stopping.is_set():
                    logger.warning("Connection to %s failed: %s: %s", self._url, type(exc).__name__, exc)
            finally:
                if self._connection is not None:
                    self.stats.disconnections += 1
                self._connection = None
                self.connected.clear()

            if self._stopping.is_set():
                break
            if max_attempts is not None and attempt >= max_attempts:
                logger.error("Giving up after %d consecutive failed attempts", attempt)
                break
            delay = self._backoff.delay(attempt)
            attempt += 1
            logger.info("Reconnecting in %.2fs (attempt %d)", delay, attempt)
            # Wait on the stop event rather than sleeping, so stop() interrupts the backoff right away.
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._stopping.wait(), timeout=delay)
        logger.info("Market data client stopped")

    async def stop(self) -> None:
        """Ask the client to stop. Closes the live connection or abandons a connection attempt in progress,
        so :meth:`run` returns promptly."""
        self._stopping.set()
        if self._connect_task is not None:
            self._connect_task.cancel()
        connection = self._connection
        if connection is not None:
            await connection.close()

    async def _open(self) -> ClientConnection:
        """Open one connection. Runs as a separate task so that :meth:`stop` can cancel a slow handshake."""
        self._connect_task = asyncio.ensure_future(
            connect(
                self._url,
                open_timeout=self._config.open_timeout_s,
                ping_interval=self._config.ping_interval_s,
                ping_timeout=self._config.ping_timeout_s,
                max_size=self._config.max_message_bytes,
                proxy=None,  # local feed: never route through a system/corporate proxy
            )
        )
        try:
            return await self._connect_task
        finally:
            self._connect_task = None

    async def _consume(self, connection: ClientConnection) -> None:
        async for raw in connection:
            self.stats.messages_received += 1
            try:
                tick = self._validator.parse(raw)
            except TickValidationError as exc:
                self.stats.messages_rejected += 1
                logger.warning("Rejected message: %s | payload=%.120r", exc.reason, raw)
                continue
            self.stats.ticks_accepted += 1
            try:
                await self._on_tick(tick)
            except Exception:
                # A downstream bug must not drop the feed connection.
                self.stats.handler_errors += 1
                logger.exception("Tick handler failed for %s", tick)
