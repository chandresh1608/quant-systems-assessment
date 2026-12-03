"""Concurrent load: several producers sharing one executor under the collective 10/s limit.

Scenario from the assignment: producer 1 submits 15 PLACE, producer 2 submits
15 MODIFY and producer 3 submits 15 CANCEL actions, all at the same time
(45 in total). Every test checks the same properties:

* no rolling one-second window holds more than 10 dispatches, checked against
  the exchange's dispatch log, the CSV timestamps and the exchange's own throttle;
* every valid action is dispatched exactly once and recorded exactly once;
* accepted requests are dispatched in FIFO (acceptance) order, overall and per producer.

The virtual-clock tests are deterministic and run instantly. The real-clock
test checks the same properties with ``time.monotonic`` and real sleeps (~4 s).
"""

from __future__ import annotations

import asyncio
import random
from collections.abc import Callable
from datetime import datetime
from decimal import Decimal

from common.csv_io import read_rows
from order_executor.clock import SystemClock
from order_executor.models import ExecutionResult, ExecutionStatus, OrderAction, OrderRequest
from order_executor.rate_limiter import max_in_rolling_window
from tests.order_executor.conftest import Harness

Factory = Callable[..., Harness]
LIMIT = 10
WINDOW = 1.0
PER_PRODUCER = 15


def requests_for(action: OrderAction, prefix: str) -> list[OrderRequest]:
    ids = [f"{prefix}{n:03d}" for n in range(1, PER_PRODUCER + 1)]
    if action is OrderAction.PLACE:
        return [OrderRequest(action, oid, "INFY", 10, Decimal("1500")) for oid in ids]
    if action is OrderAction.MODIFY:
        return [OrderRequest(action, oid, None, 20, Decimal("1501")) for oid in ids]
    return [OrderRequest(action, oid) for oid in ids]


async def seed_book(h: Harness) -> None:
    """Directly place the orders that the MODIFY and CANCEL producers will act on (no rate-limit slots used)."""
    for prefix in ("M", "C"):
        for req in requests_for(OrderAction.PLACE, prefix):
            h.exchange._apply(req)  # set up exchange state only; not a dispatch


async def producer(h: Harness, requests: list[OrderRequest], jitter: random.Random | None) -> list[ExecutionResult]:
    """Submit every request concurrently (a burst) and wait for all results."""

    async def one(req: OrderRequest) -> ExecutionResult:
        if jitter is not None:
            for _ in range(jitter.randint(0, 3)):
                await asyncio.sleep(0)  # vary the interleaving between producers
        return await h.executor.submit(req)

    return list(await asyncio.gather(*(one(r) for r in requests)))


def assert_rate_limit_respected(h: Harness, expected: int) -> None:
    records = h.exchange.records
    assert len(records) == expected

    # 1. Dispatch log (monotonic): the strict sliding-window invariant.
    times = [r.dispatched_at_monotonic for r in records]
    assert times == sorted(times)
    for i in range(len(times) - LIMIT):
        assert times[i + LIMIT] - times[i] >= WINDOW
    assert max_in_rolling_window(times, WINDOW) <= LIMIT

    # 2. The exchange's own throttle (independent of the limiter) saw no breach.
    assert h.exchange.rate_limit_violations == 0
    assert all(r.status != "RATE_LIMIT_EXCEEDED" for r in records)

    # 3. The persisted CSV says the same, using its UTC timestamps.
    rows = read_rows(h.csv_path)
    assert len(rows) == expected
    utc = [datetime.fromisoformat(row["timestamp"]) for row in rows]
    seconds = [(t - utc[0]).total_seconds() for t in utc]
    assert max_in_rolling_window(seconds, WINDOW) <= LIMIT


def assert_fifo(h: Harness, results: list[list[ExecutionResult]], *, submission_order_known: bool = True) -> None:
    flat = [r for group in results for r in group]
    by_sequence = sorted(flat, key=lambda r: r.sequence or 0)
    dispatched_ids = [rec.order_id for rec in h.exchange.records]
    # Global FIFO: exchange order == acceptance (sequence) order.
    assert dispatched_ids == [r.request.order_id for r in by_sequence]
    # Per producer: each producer's actions reach the exchange in the order it submitted them.
    # (Skipped when a producer randomly delays its own submissions, since list order is then not submission order.)
    for group in results if submission_order_known else []:
        own = {r.request.order_id for r in group}
        assert [oid for oid in dispatched_ids if oid in own] == [r.request.order_id for r in group]
    # Sequence numbers are unique and contiguous: nothing was lost or duplicated.
    assert sorted(r.sequence for r in flat) == list(range(1, len(flat) + 1))


async def test_three_producers_45_actions_virtual_clock(make_harness: Factory) -> None:
    h = make_harness()  # VirtualClock: deterministic and instant
    await seed_book(h)
    await h.executor.start()
    results = await asyncio.gather(
        producer(h, requests_for(OrderAction.PLACE, "P"), None),
        producer(h, requests_for(OrderAction.MODIFY, "M"), None),
        producer(h, requests_for(OrderAction.CANCEL, "C"), None),
    )
    await h.executor.stop()

    flat = [r for group in results for r in group]
    assert len(flat) == 45
    assert all(r.dispatched for r in flat)
    assert sorted(r.status for r in flat) == sorted(
        [ExecutionStatus.ACCEPTED] * 15 + [ExecutionStatus.MODIFIED] * 15 + [ExecutionStatus.CANCELLED] * 15
    )
    assert_rate_limit_respected(h, 45)
    assert_fifo(h, list(results))
    # The limit is collective: the 45 actions need 5 windows (10+10+10+10+5), not 2 (15 per type).
    times = [r.dispatched_at_monotonic for r in h.exchange.records]
    assert times[-1] - times[0] >= 4 * WINDOW
    assert h.limiter.stats.granted == 45


async def test_many_producers_randomised_interleaving_virtual_clock(make_harness: Factory) -> None:
    rng = random.Random(99)
    h = make_harness()
    await h.executor.start()
    producers = []
    for p in range(8):
        reqs = [OrderRequest(OrderAction.PLACE, f"X{p}-{n}", "TCS", 1, Decimal(1)) for n in range(25)]
        producers.append(producer(h, reqs, rng))
    results = await asyncio.gather(*producers)
    await h.executor.stop()
    assert_rate_limit_respected(h, 200)
    assert_fifo(h, list(results), submission_order_known=False)


async def test_mixed_valid_and_invalid_requests_under_load(make_harness: Factory) -> None:
    h = make_harness()
    await h.executor.start()
    valid = [OrderRequest(OrderAction.PLACE, f"V{n}", "INFY", 1, Decimal(1)) for n in range(20)]
    invalid = [{"action": "PLACE", "order_id": f"I{n}", "instrument": "INFY", "quantity": -1, "price": 1} for n in range(10)]
    results = await asyncio.gather(*(h.executor.submit(r) for r in [*valid, *invalid]))
    await h.executor.stop()
    assert sum(r.status is ExecutionStatus.ACCEPTED for r in results) == 20
    assert sum(r.status is ExecutionStatus.REJECTED and not r.dispatched for r in results) == 10
    assert_rate_limit_respected(h, 20)  # invalid requests never reached the limiter or the exchange


async def test_three_producers_45_actions_real_clock(make_harness: Factory) -> None:
    """The same scenario in real time with time.monotonic(): takes about 4 seconds by design."""
    h = make_harness(clock=SystemClock(), latency_s=0.002)
    await seed_book(h)
    await h.executor.start()
    loop = asyncio.get_running_loop()
    started = loop.time()
    results = await asyncio.gather(
        producer(h, requests_for(OrderAction.PLACE, "P"), None),
        producer(h, requests_for(OrderAction.MODIFY, "M"), None),
        producer(h, requests_for(OrderAction.CANCEL, "C"), None),
    )
    elapsed = loop.time() - started
    await h.executor.stop()

    assert all(r.ok for group in results for r in group)
    assert_rate_limit_respected(h, 45)
    assert_fifo(h, list(results))
    assert elapsed >= 4 * WINDOW
