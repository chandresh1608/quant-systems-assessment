"""Strategy fan-out: subscription filtering, isolation of slow/failing strategies, overflow, shutdown."""

from __future__ import annotations

import asyncio

import pytest

from market_data.config import OverflowPolicy
from market_data.models import Tick
from market_data.strategies import LoggingStrategy, default_strategies
from market_data.strategy_manager import Strategy, StrategyManager
from tests.market_data.conftest import make_tick


class RecordingStrategy(Strategy):
    def __init__(self, name: str, instruments: set[str] | None = None) -> None:
        super().__init__(name, instruments)
        self.ticks: list[Tick] = []
        self.stopped = False

    async def on_tick(self, tick: Tick) -> None:
        self.ticks.append(tick)

    async def on_stop(self) -> None:
        self.stopped = True


class BlockedStrategy(Strategy):
    """Never finishes a tick until released: simulates a stuck or very slow strategy."""

    def __init__(self, name: str, instruments: set[str] | None = None) -> None:
        super().__init__(name, instruments)
        self.release = asyncio.Event()
        self.ticks: list[Tick] = []

    async def on_tick(self, tick: Tick) -> None:
        await self.release.wait()
        self.ticks.append(tick)


class FailingStrategy(RecordingStrategy):
    async def on_tick(self, tick: Tick) -> None:
        if tick.ltq == 13:
            raise RuntimeError("strategy bug")
        await super().on_tick(tick)


async def settle(manager: StrategyManager, timeout: float = 1.0) -> None:
    """Let worker tasks drain their queues."""
    for _ in range(int(timeout / 0.01)):
        await asyncio.sleep(0.01)
        if all(s.delivered == s.processed + s.errors + s.dropped for s in manager.stats().values()):
            return


async def test_ticks_routed_only_to_subscribed_strategies() -> None:
    manager = StrategyManager()
    infy, tcs, everything = RecordingStrategy("infy", {"INFY"}), RecordingStrategy("tcs", {"TCS"}), RecordingStrategy("all")
    for s in (infy, tcs, everything):
        manager.register(s)
    await manager.start()

    ticks = [make_tick("INFY", 1), make_tick("TCS", 2), make_tick("WIPRO", 3), make_tick("INFY", 4)]
    delivered = [manager.publish(t) for t in ticks]
    await settle(manager)

    assert delivered == [2, 2, 1, 2]
    assert [t.instrument for t in infy.ticks] == ["INFY", "INFY"]
    assert [t.instrument for t in tcs.ticks] == ["TCS"]
    assert everything.ticks == ticks  # per-strategy order is preserved
    await manager.stop()


async def test_strategy_with_multiple_instruments() -> None:
    manager = StrategyManager()
    s = RecordingStrategy("pair", {"INFY", "TCS"})
    manager.register(s)
    await manager.start()
    for symbol in ("INFY", "TCS", "RELIANCE", "WIPRO"):
        manager.publish(make_tick(symbol))
    await settle(manager)
    assert sorted(t.instrument for t in s.ticks) == ["INFY", "TCS"]
    await manager.stop()


async def test_slow_strategy_does_not_block_publisher_or_other_strategies() -> None:
    manager = StrategyManager(default_queue_size=5)
    slow = BlockedStrategy("slow", {"INFY"})
    fast = RecordingStrategy("fast", {"INFY"})
    manager.register(slow)
    manager.register(fast)
    await manager.start()

    # publish() is synchronous: if it could block, this loop would hang.
    for i in range(100):
        manager.publish(make_tick("INFY", i, ltq=i + 1))
        await asyncio.sleep(0)
    await asyncio.sleep(0.05)

    assert len(fast.ticks) == 100
    stats = manager.stats()["slow"]
    assert stats.dropped > 0
    slow.release.set()
    await manager.stop()


async def test_drop_oldest_keeps_the_most_recent_ticks() -> None:
    manager = StrategyManager(default_queue_size=3, default_overflow_policy=OverflowPolicy.DROP_OLDEST)
    slow = BlockedStrategy("slow")
    manager.register(slow)
    await manager.start()
    await asyncio.sleep(0)
    manager.publish(make_tick(ltq=1))
    await asyncio.sleep(0)  # the worker takes tick 1 and blocks on it
    for q in range(2, 8):
        manager.publish(make_tick(ltq=q))
    slow.release.set()
    await manager.stop()
    assert [t.ltq for t in slow.ticks] == [1, 5, 6, 7]
    assert manager.stats()["slow"].dropped == 3


async def test_drop_newest_keeps_the_backlog() -> None:
    manager = StrategyManager()
    slow = BlockedStrategy("slow")
    manager.register(slow, queue_size=3, overflow_policy=OverflowPolicy.DROP_NEWEST)
    await manager.start()
    await asyncio.sleep(0)
    manager.publish(make_tick(ltq=1))
    await asyncio.sleep(0)
    results = [manager.publish(make_tick(ltq=q)) for q in range(2, 8)]
    slow.release.set()
    await manager.stop()
    assert results == [1, 1, 1, 0, 0, 0]
    assert [t.ltq for t in slow.ticks] == [1, 2, 3, 4]


async def test_failing_strategy_is_isolated() -> None:
    manager = StrategyManager()
    failing = FailingStrategy("failing")
    healthy = RecordingStrategy("healthy")
    manager.register(failing)
    manager.register(healthy)
    await manager.start()
    for q in (12, 13, 14):
        manager.publish(make_tick(ltq=q))
    await settle(manager)
    assert [t.ltq for t in failing.ticks] == [12, 14]  # the worker survived the exception
    assert manager.stats()["failing"].errors == 1
    assert len(healthy.ticks) == 3
    await manager.stop()


async def test_graceful_stop_drains_queues_and_calls_on_stop() -> None:
    manager = StrategyManager()
    s = RecordingStrategy("s")
    manager.register(s)
    await manager.start()
    for i in range(50):
        manager.publish(make_tick(seconds=i))
    await manager.stop(drain_timeout_s=1.0)
    assert len(s.ticks) == 50
    assert s.stopped


async def test_stop_times_out_on_stuck_strategy() -> None:
    manager = StrategyManager()
    stuck = BlockedStrategy("stuck")
    manager.register(stuck)
    await manager.start()
    manager.publish(make_tick())
    await asyncio.wait_for(manager.stop(drain_timeout_s=0.05), timeout=1.0)


async def test_register_after_start_and_duplicate_names() -> None:
    manager = StrategyManager()
    await manager.start()
    late = RecordingStrategy("late", {"TCS"})
    manager.register(late)
    manager.publish(make_tick("TCS"))
    await settle(manager)
    assert len(late.ticks) == 1
    with pytest.raises(ValueError):
        manager.register(RecordingStrategy("late"))
    await manager.stop()


async def test_default_demo_strategies_are_infy_and_tcs() -> None:
    infy, tcs = default_strategies()
    assert isinstance(infy, LoggingStrategy)
    assert infy.instruments == frozenset({"INFY"})
    assert tcs.instruments == frozenset({"TCS"})
    manager = StrategyManager()
    manager.register(infy)
    manager.register(tcs)
    await manager.start()
    for symbol in ("INFY", "TCS", "WIPRO", "INFY"):
        manager.publish(make_tick(symbol))
    await manager.stop()
    assert infy.tick_count == 2 and tcs.tick_count == 1
