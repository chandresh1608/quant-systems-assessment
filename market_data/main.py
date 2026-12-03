"""Command-line entry point for the market data module.

Modes::

    python -m market_data.main                          # publisher + consumer in one process
    python -m market_data.main --mode consumer --url ws://127.0.0.1:8765
    python -m market_data.main --mode publisher         # same as market_data.market_data_publisher

Press Ctrl+C to stop gracefully: open candles are flushed to CSV before the process exits.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
from dataclasses import replace
from datetime import timedelta
from pathlib import Path

from common.logging_setup import configure_logging
from common.runtime import install_stop_signal_handlers, wait_for_stop
from market_data.config import LOG_DIR, ConsumerConfig, PublisherConfig
from market_data.market_data_publisher import MarketDataPublisher, run_publisher
from market_data.pipeline import MarketDataPipeline
from market_data.strategies import default_strategies

logger = logging.getLogger("market_data.main")


def build_arg_parser() -> argparse.ArgumentParser:
    """Command-line options for the market data module."""
    consumer = ConsumerConfig()
    publisher = PublisherConfig()
    parser = argparse.ArgumentParser(description="Live market data module")
    parser.add_argument("--mode", choices=("all", "consumer", "publisher"), default="all")
    parser.add_argument("--url", default=None, help="feed URL for --mode consumer (default: ws://HOST:PORT)")
    parser.add_argument("--host", default=publisher.host)
    parser.add_argument("--port", type=int, default=publisher.port)
    parser.add_argument("--tick-interval", type=float, default=publisher.tick_interval_s)
    parser.add_argument("--clean", action="store_true", help="publisher: no fault injection")
    parser.add_argument("--seed", type=int, default=None)
    parser.add_argument(
        "--candle-seconds",
        type=int,
        default=int(consumer.candle_interval.total_seconds()),
        help="candle interval (60 = one-minute candles)",
    )
    parser.add_argument(
        "--lateness", type=float, default=consumer.allowed_lateness.total_seconds(), help="allowed lateness (s)"
    )
    parser.add_argument("--csv", type=Path, default=consumer.candles_csv_path, help="candle CSV path")
    parser.add_argument("--duration", type=float, default=None, help="stop automatically after N seconds")
    parser.add_argument("--log-level", default="INFO")
    return parser


async def run(args: argparse.Namespace) -> None:
    """Run the selected mode until Ctrl+C, SIGTERM or ``--duration`` ends it."""
    publisher_config = PublisherConfig(host=args.host, port=args.port, tick_interval_s=args.tick_interval, seed=args.seed)
    if args.clean:
        publisher_config = replace(publisher_config, malformed_ratio=0.0, duplicate_ratio=0.0, out_of_order_ratio=0.0)
    if args.mode == "publisher":
        await run_publisher(publisher_config, args.duration)
        return

    consumer_config = replace(
        ConsumerConfig(),
        url=args.url or f"ws://{args.host}:{args.port}",
        candle_interval=timedelta(seconds=args.candle_seconds),
        allowed_lateness=timedelta(seconds=args.lateness),
        candles_csv_path=args.csv,
    )
    stop_event = asyncio.Event()
    install_stop_signal_handlers(stop_event)

    publisher = MarketDataPublisher(publisher_config) if args.mode == "all" else None
    pipeline = MarketDataPipeline(consumer_config, default_strategies())
    try:
        if publisher is not None:
            await publisher.start()
        await pipeline.start()
        await wait_for_stop(stop_event, args.duration)
    finally:
        # Stop the consumer first so it does not see the feed vanish and start reconnecting.
        await pipeline.stop()
        if publisher is not None:
            await publisher.stop()


def main(argv: list[str] | None = None) -> int:
    """Entry point for ``python -m market_data.main``."""
    args = build_arg_parser().parse_args(argv)
    log_file = configure_logging(f"market_data_{args.mode}", LOG_DIR, args.log_level)
    logger.info("Logging to %s", log_file)
    try:
        asyncio.run(run(args))
    except KeyboardInterrupt:
        logger.warning("Forced exit")
        return 130
    except OSError as exc:  # e.g. the port is already in use
        logger.error("Startup failed: %s", exc)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
