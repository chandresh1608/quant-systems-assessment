"""Fixtures for order executor tests."""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from pathlib import Path

import pytest

from order_executor.clock import Clock, VirtualClock
from order_executor.config import ExecutorConfig
from order_executor.rate_limiter import SlidingWindowRateLimiter
from order_executor.simulated_exchange import FailureInjector, SimulatedExchange
from order_executor.trade_executor import TradeOrderExecutor


@dataclass
class Harness:
    executor: TradeOrderExecutor
    exchange: SimulatedExchange
    limiter: SlidingWindowRateLimiter
    clock: Clock
    csv_path: Path


HarnessFactory = Callable[..., "Harness"]


@pytest.fixture
async def make_harness(tmp_path: Path) -> AsyncIterator[Callable[..., Harness]]:
    """Builds started executors on a virtual clock by default. Stops each one at teardown."""
    created: list[Harness] = []

    def factory(
        *,
        clock: Clock | None = None,
        max_actions: int = 10,
        window_s: float = 1.0,
        latency_s: float = 0.0,
        failure_injector: FailureInjector | None = None,
        exchange_timeout_s: float = 5.0,
    ) -> Harness:
        clock = clock or VirtualClock()
        csv_path = tmp_path / "orders" / "executed_orders.csv"
        exchange = SimulatedExchange(
            csv_path,
            clock=clock,
            latency_s=latency_s,
            failure_injector=failure_injector,
            max_actions=max_actions,
            window_s=window_s,
        )
        limiter = SlidingWindowRateLimiter(max_actions, window_s, clock)
        config = ExecutorConfig(exchange_timeout_s=exchange_timeout_s, executed_orders_csv_path=csv_path)
        harness = Harness(TradeOrderExecutor(exchange, limiter, config), exchange, limiter, clock, csv_path)
        created.append(harness)
        return harness

    yield factory
    for harness in created:
        await harness.executor.stop(drain=False)
