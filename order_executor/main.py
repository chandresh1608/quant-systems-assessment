"""Demo entry point: several concurrent producers sharing one rate-limited executor.

::

    python -m order_executor.main                      # 3 producers x 15 actions = 45 actions
    python -m order_executor.main --orders 30 --latency 0.02 --failure-rate 0.05

Producers (they all run at the same time):

* ``placer``    PLACEs ORD001..ORDnnn.
* ``modifier``  MODIFYs each order once its PLACE has been acknowledged.
* ``canceller`` CANCELs each order once its MODIFY has been acknowledged.

This produces 3 x N actions in bursts well above 10/s. At the end, a summary
reports the busiest rolling one-second window, taken from the exchange's own
dispatch log.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import random
import time
from collections import Counter
from dataclasses import replace
from decimal import Decimal
from pathlib import Path

from common.logging_setup import configure_logging
from common.runtime import install_stop_signal_handlers
from order_executor.clock import SystemClock
from order_executor.config import LOG_DIR, ExecutorConfig, RateLimitConfig
from order_executor.models import ExecutionResult
from order_executor.rate_limiter import SlidingWindowRateLimiter, max_in_rolling_window
from order_executor.simulated_exchange import SimulatedExchange
from order_executor.trade_executor import TradeOrderExecutor

logger = logging.getLogger("order_executor.main")

INSTRUMENTS: dict[str, Decimal] = {
    "INFY": Decimal("1500"),
    "TCS": Decimal("3500"),
    "RELIANCE": Decimal("2500"),
    "WIPRO": Decimal("450"),
}


class OrderLifecycle:
    """Per-order events that let the modifier and canceller wait for the previous step to be acknowledged."""

    def __init__(self, order_ids: list[str]) -> None:
        self.placed = {oid: asyncio.Event() for oid in order_ids}
        self.modified = {oid: asyncio.Event() for oid in order_ids}


async def placer(executor: TradeOrderExecutor, ids: list[str], life: OrderLifecycle, rng: random.Random) -> list[ExecutionResult]:
    """Fire every PLACE at once (a burst) and mark each order as placed when its ack arrives."""

    async def one(order_id: str) -> ExecutionResult:
        instrument = rng.choice(list(INSTRUMENTS))
        price = INSTRUMENTS[instrument] + Decimal(rng.randint(-20, 20))
        try:
            return await executor.place(order_id, instrument, rng.randint(1, 100), price)
        finally:
            life.placed[order_id].set()  # always release the waiter, even if the PLACE failed

    return list(await asyncio.gather(*(one(oid) for oid in ids)))


async def modifier(executor: TradeOrderExecutor, ids: list[str], life: OrderLifecycle, rng: random.Random) -> list[ExecutionResult]:
    """MODIFY each order as soon as its PLACE has been acknowledged."""

    async def one(order_id: str) -> ExecutionResult:
        await life.placed[order_id].wait()
        try:
            return await executor.modify(order_id, quantity=rng.randint(1, 100))
        finally:
            life.modified[order_id].set()

    return list(await asyncio.gather(*(one(oid) for oid in ids)))


async def canceller(executor: TradeOrderExecutor, ids: list[str], life: OrderLifecycle) -> list[ExecutionResult]:
    """CANCEL each order as soon as its MODIFY has been acknowledged."""

    async def one(order_id: str) -> ExecutionResult:
        await life.modified[order_id].wait()
        return await executor.cancel(order_id)

    return list(await asyncio.gather(*(one(oid) for oid in ids)))


def build_arg_parser() -> argparse.ArgumentParser:
    """Command-line options for the order executor demo."""
    defaults = ExecutorConfig()
    parser = argparse.ArgumentParser(description="Rate-limited trade order executor demo")
    parser.add_argument("--orders", type=int, default=15, help="orders per lifecycle (actions = 3 x orders)")
    parser.add_argument("--max-actions", type=int, default=defaults.rate_limit.max_actions)
    parser.add_argument("--window", type=float, default=defaults.rate_limit.window_s)
    parser.add_argument("--latency", type=float, default=0.005, help="simulated exchange latency (s)")
    parser.add_argument("--failure-rate", type=float, default=0.0, help="probability an action fails at the exchange")
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--csv", type=Path, default=defaults.executed_orders_csv_path)
    parser.add_argument("--log-level", default="INFO")
    return parser


async def run(args: argparse.Namespace) -> int:
    """Run the demo. Returns a process exit code (non-zero if the exchange saw a throttle breach)."""
    rng = random.Random(args.seed)
    config = replace(
        ExecutorConfig(),
        rate_limit=RateLimitConfig(args.max_actions, args.window),
        executed_orders_csv_path=args.csv,
    )
    clock = SystemClock()
    failure_rng = random.Random(args.seed + 1)
    exchange = SimulatedExchange(
        config.executed_orders_csv_path,
        clock=clock,
        latency_s=args.latency,
        failure_injector=(lambda _req: failure_rng.random() < args.failure_rate) if args.failure_rate > 0 else None,
        max_actions=config.rate_limit.max_actions,
        window_s=config.rate_limit.window_s,
    )
    limiter = SlidingWindowRateLimiter(config.rate_limit.max_actions, config.rate_limit.window_s, clock=clock)
    executor = TradeOrderExecutor(exchange, limiter, config)

    stop_event = asyncio.Event()
    install_stop_signal_handlers(stop_event)
    ids = [f"ORD{n:03d}" for n in range(1, args.orders + 1)]
    life = OrderLifecycle(ids)

    started = time.perf_counter()
    async with executor:
        work = asyncio.gather(
            placer(executor, ids, life, rng),
            modifier(executor, ids, life, rng),
            canceller(executor, ids, life),
        )
        stopper = asyncio.ensure_future(stop_event.wait())
        try:
            done, _ = await asyncio.wait({work, stopper}, return_when=asyncio.FIRST_COMPLETED)
        except asyncio.CancelledError:
            logger.info("Interrupt received; shutting down")
            asyncio.current_task().uncancel()  # type: ignore[union-attr]
            done = set()
        stopper.cancel()
        if work not in done:
            work.cancel()
            await asyncio.gather(work, return_exceptions=True)
    elapsed = time.perf_counter() - started

    return report(exchange, config, elapsed)


def report(exchange: SimulatedExchange, config: ExecutorConfig, elapsed: float) -> int:
    """Log a summary of the run and return the exit code."""
    records = exchange.records
    statuses = Counter(record.status for record in records)
    actions = Counter(record.action.value for record in records)
    window = config.rate_limit.window_s
    busiest = max_in_rolling_window((r.dispatched_at_monotonic for r in records), window)
    logger.info("=" * 72)
    logger.info("Dispatched actions : %d in %.2fs", len(records), elapsed)
    logger.info("By action          : %s", dict(actions))
    logger.info("By status          : %s", dict(statuses))
    logger.info("Busiest %.1fs window: %d (limit %d)", window, busiest, config.rate_limit.max_actions)
    logger.info("Exchange violations: %d", exchange.rate_limit_violations)
    logger.info("Audit CSV          : %s", config.executed_orders_csv_path)
    logger.info("=" * 72)
    return 0 if exchange.rate_limit_violations == 0 and busiest <= config.rate_limit.max_actions else 1


def main(argv: list[str] | None = None) -> int:
    """Entry point for ``python -m order_executor.main``."""
    args = build_arg_parser().parse_args(argv)
    configure_logging("order_executor", LOG_DIR, args.log_level)
    try:
        return asyncio.run(run(args))
    except KeyboardInterrupt:
        logger.warning("Forced exit")
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
