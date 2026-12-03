"""Local WebSocket server that broadcasts simulated live ticks.

Run it on its own with::

    python -m market_data.market_data_publisher --port 8765

Every connected client receives the same stream, so it acts like a single
exchange feed. To exercise the consumer's defences, the publisher can
deliberately send malformed messages, duplicate ticks and out-of-order ticks at
configurable rates. These can be switched off with ``--clean``.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import logging
import random
from dataclasses import replace
from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal

from websockets.asyncio.server import Server, ServerConnection, broadcast, serve

from common.logging_setup import configure_logging
from common.runtime import install_stop_signal_handlers, wait_for_stop
from market_data.config import LOG_DIR, PublisherConfig
from market_data.models import Tick

logger = logging.getLogger(__name__)

_MALFORMED_SAMPLES: tuple[str, ...] = (
    "this is not json",
    '{"instrument": "", "timestamp": "2026-11-17T09:15:00.125Z", "ltp": 100.0, "ltq": 1}',
    '{"instrument": "INFY", "timestamp": "not-a-time", "ltp": 100.0, "ltq": 1}',
    '{"instrument": "INFY", "timestamp": "2026-11-17T09:15:00.125Z", "ltp": -5, "ltq": 1}',
    '{"instrument": "TCS", "timestamp": "2026-11-17T09:15:00.125Z", "ltp": 100.0, "ltq": 0}',
    '["INFY", 100.0]',
)


class TickGenerator:
    """Produces random-walk ticks for a fixed set of instruments. Pure and synchronous, so it is easy to test."""

    def __init__(self, config: PublisherConfig, rng: random.Random) -> None:
        if not config.instruments:
            raise ValueError("at least one instrument is required")
        self._config = config
        self._rng = rng
        self._prices: dict[str, Decimal] = dict(config.instruments)
        self._symbols = list(self._prices)

    def next_tick(self, now: datetime) -> Tick:
        """Move a random instrument's price one step and return the resulting tick, stamped ``now``."""
        instrument = self._rng.choice(self._symbols)
        current = self._prices[instrument]
        move = Decimal(str(self._rng.gauss(0.0, self._config.volatility)))
        candidate = current * (Decimal(1) + move)
        size = self._config.tick_size
        price = (candidate / size).quantize(Decimal(1), rounding=ROUND_HALF_UP) * size
        price = max(price, size)
        self._prices[instrument] = price
        quantity = self._rng.randint(1, self._config.max_quantity)
        return Tick(instrument=instrument, timestamp=now, ltp=price, ltq=quantity)


class MarketDataPublisher:
    """WebSocket server that broadcasts simulated ticks to every connected client."""

    def __init__(self, config: PublisherConfig | None = None) -> None:
        self._config = config or PublisherConfig()
        self._rng = random.Random(self._config.seed)
        self._generator = TickGenerator(self._config, self._rng)
        self._clients: set[ServerConnection] = set()
        self._server: Server | None = None
        self._producer_task: asyncio.Task[None] | None = None
        self._held_back: str | None = None
        self.messages_sent = 0

    @property
    def port(self) -> int:
        """The port actually bound. Useful when the configured port is 0 (pick any free port)."""
        if self._server is None:
            raise RuntimeError("publisher is not running")
        return int(self._server.sockets[0].getsockname()[1])

    @property
    def url(self) -> str:
        """The WebSocket URL clients should connect to."""
        return f"ws://{self._config.host}:{self.port}"

    @property
    def client_count(self) -> int:
        """Number of currently connected clients."""
        return len(self._clients)

    async def start(self) -> None:
        """Bind the server and start broadcasting."""
        if self._server is not None:
            raise RuntimeError("publisher already started")
        self._server = await serve(self._handle_client, self._config.host, self._config.port)
        self._producer_task = asyncio.create_task(self._produce(), name="tick-producer")
        logger.info(
            "Publisher listening on %s (instruments=%s, interval=%.3fs)",
            self.url,
            ",".join(self._config.instruments),
            self._config.tick_interval_s,
        )

    async def stop(self) -> None:
        """Stop producing, close all client connections and release the port."""
        if self._producer_task is not None:
            self._producer_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._producer_task
            self._producer_task = None
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None
            logger.info("Publisher stopped after %d messages", self.messages_sent)

    async def __aenter__(self) -> MarketDataPublisher:
        await self.start()
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.stop()

    async def _handle_client(self, connection: ServerConnection) -> None:
        self._clients.add(connection)
        logger.info("Client connected: %s (total=%d)", connection.remote_address, len(self._clients))
        try:
            # The feed only sends, so wait until the client leaves. wait_closed() avoids
            # buffering inbound frames the way iterating over the connection would.
            await connection.wait_closed()
        finally:
            self._clients.discard(connection)
            logger.info("Client disconnected: %s (total=%d)", connection.remote_address, len(self._clients))

    def _next_messages(self) -> list[str]:
        """Build the next message batch, applying the configured fault injection."""
        cfg = self._config
        roll = self._rng.random()
        if roll < cfg.malformed_ratio:
            return [self._rng.choice(_MALFORMED_SAMPLES)]

        payload = json.dumps(self._generator.next_tick(datetime.now(UTC)).to_message())
        messages: list[str] = []
        if self._held_back is None and self._rng.random() < cfg.out_of_order_ratio:
            # Hold this tick back; it is sent after the next one with its original timestamp.
            self._held_back = payload
            return messages
        messages.append(payload)
        if self._held_back is not None:
            messages.append(self._held_back)
            self._held_back = None
        if self._rng.random() < cfg.duplicate_ratio:
            messages.append(payload)
        return messages

    async def _produce(self) -> None:
        interval = self._config.tick_interval_s
        loop = asyncio.get_running_loop()
        next_at = loop.time()
        while True:
            for message in self._next_messages():
                # broadcast() never blocks: a client whose write buffer is full is skipped
                # (and logged by websockets), so one slow consumer cannot stall the feed.
                broadcast(self._clients, message)
                self.messages_sent += 1
            # Schedule against absolute times so the rate does not drift with processing time.
            next_at += interval
            await asyncio.sleep(max(0.0, next_at - loop.time()))


def build_arg_parser() -> argparse.ArgumentParser:
    """Command-line options for running the publisher on its own."""
    defaults = PublisherConfig()
    parser = argparse.ArgumentParser(description="Simulated live market data WebSocket publisher")
    parser.add_argument("--host", default=defaults.host)
    parser.add_argument("--port", type=int, default=defaults.port)
    parser.add_argument("--interval", type=float, default=defaults.tick_interval_s, help="seconds between ticks")
    parser.add_argument("--seed", type=int, default=None, help="random seed for a reproducible feed")
    parser.add_argument("--clean", action="store_true", help="disable malformed/duplicate/out-of-order injection")
    parser.add_argument("--duration", type=float, default=None, help="stop automatically after N seconds")
    parser.add_argument("--log-level", default="INFO")
    return parser


def config_from_args(args: argparse.Namespace) -> PublisherConfig:
    """Build a :class:`PublisherConfig` from parsed command-line arguments."""
    config = PublisherConfig(host=args.host, port=args.port, tick_interval_s=args.interval, seed=args.seed)
    if args.clean:
        config = replace(config, malformed_ratio=0.0, duplicate_ratio=0.0, out_of_order_ratio=0.0)
    return config


async def run_publisher(config: PublisherConfig, duration_s: float | None = None) -> None:
    """Run the publisher until interrupted or until ``duration_s`` seconds have passed."""
    stop_event = asyncio.Event()
    install_stop_signal_handlers(stop_event)
    async with MarketDataPublisher(config):
        await wait_for_stop(stop_event, duration_s)


def main(argv: list[str] | None = None) -> int:
    """Entry point for ``python -m market_data.market_data_publisher``."""
    args = build_arg_parser().parse_args(argv)
    configure_logging("market_data_publisher", LOG_DIR, args.log_level)
    try:
        asyncio.run(run_publisher(config_from_args(args), args.duration))
    except KeyboardInterrupt:
        logger.warning("Forced exit")
        return 130
    except OSError as exc:  # e.g. the port is already in use
        logger.error("Publisher failed to start: %s", exc)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
