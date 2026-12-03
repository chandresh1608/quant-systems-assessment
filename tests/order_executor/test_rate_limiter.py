"""Sliding-window rate limiter: rolling-window correctness, boundaries, FIFO, cancellation."""

from __future__ import annotations

import asyncio
import random

import pytest

from order_executor.clock import SystemClock, VirtualClock
from order_executor.rate_limiter import (
    RateLimiterClosedError,
    SlidingWindowRateLimiter,
    max_in_rolling_window,
)


def assert_window_invariant(grants: list[float], limit: int, window: float) -> None:
    """For every i: grant[i + limit] - grant[i] >= window. This is the strict rolling-window guarantee."""
    for i in range(len(grants) - limit):
        assert grants[i + limit] - grants[i] >= window, f"grants {i}..{i + limit} span < {window}s"
    assert max_in_rolling_window(grants, window) <= limit


async def test_first_ten_immediate_eleventh_waits_exactly_one_window() -> None:
    clock = VirtualClock(start=0.0)
    limiter = SlidingWindowRateLimiter(10, 1.0, clock)
    grants = [await limiter.acquire() for _ in range(11)]
    assert grants[:10] == [0.0] * 10
    assert grants[10] == pytest.approx(1.0)
    assert clock.sleeps == [pytest.approx(1.0)]  # one exact sleep, no polling


async def test_rolling_not_fixed_window() -> None:
    """A fixed one-second bucket would allow 10 at t=0.9 and 10 more at t=1.0. A rolling window must not."""
    clock = VirtualClock(start=0.0)
    limiter = SlidingWindowRateLimiter(10, 1.0, clock)
    clock.advance(0.9)
    burst_one = [await limiter.acquire() for _ in range(10)]
    clock.advance(0.1)  # t = 1.0, a fixed-window counter would reset here
    burst_two = [await limiter.acquire() for _ in range(10)]
    assert burst_one == [pytest.approx(0.9)] * 10
    assert all(t >= 1.9 - 1e-9 for t in burst_two)
    assert_window_invariant(burst_one + burst_two, 10, 1.0)


async def test_slots_free_up_one_by_one_as_old_grants_expire() -> None:
    clock = VirtualClock(start=0.0)
    limiter = SlidingWindowRateLimiter(3, 1.0, clock)
    for offset in (0.0, 0.2, 0.4):
        clock.advance(offset - clock.monotonic())
        await limiter.acquire()
    # Window is full ([0.0, 0.2, 0.4]); the next slots open at 1.0, 1.2, 1.4.
    more = [await limiter.acquire() for _ in range(3)]
    assert more == [pytest.approx(1.0), pytest.approx(1.2), pytest.approx(1.4)]


async def test_boundary_grant_exactly_one_window_later_is_allowed() -> None:
    clock = VirtualClock(start=0.0)
    limiter = SlidingWindowRateLimiter(1, 1.0, clock)
    assert await limiter.acquire() == 0.0
    clock.advance(1.0)
    assert await limiter.acquire() == 1.0  # [0, 1) and [1, 2) do not overlap
    assert clock.sleeps == []


async def test_concurrent_acquirers_never_exceed_limit_and_are_fifo() -> None:
    clock = VirtualClock(start=0.0)
    limiter = SlidingWindowRateLimiter(10, 1.0, clock)
    order: list[int] = []
    grants: list[float] = []

    async def worker(i: int) -> None:
        t = await limiter.acquire()
        order.append(i)
        grants.append(t)

    await asyncio.gather(*(worker(i) for i in range(45)))
    assert order == list(range(45))  # granted in the order acquire() was called
    assert grants == sorted(grants)
    assert_window_invariant(grants, 10, 1.0)
    assert max(grants) == pytest.approx(4.0)  # 45 actions: 0,1,2,3 s for 10 each, then 4 s for the last 5


async def test_randomised_arrivals_preserve_invariant_over_long_run() -> None:
    rng = random.Random(1234)
    clock = VirtualClock(start=0.0)
    limiter = SlidingWindowRateLimiter(10, 1.0, clock)
    grants: list[float] = []
    for _ in range(3_000):
        clock.advance(rng.choice([0.0, 0.0, 0.001, 0.01, 0.05, 0.2]))
        grants.append(await limiter.acquire())
    assert_window_invariant(grants, 10, 1.0)
    assert limiter.stats.granted == 3_000
    assert limiter.stats.throttled > 0


async def test_cancelled_waiter_does_not_consume_a_slot() -> None:
    clock = SystemClock()
    limiter = SlidingWindowRateLimiter(2, 0.2, clock)
    await limiter.acquire()
    await limiter.acquire()
    waiter = asyncio.create_task(limiter.acquire())  # holds the lock while sleeping for a slot
    queued = asyncio.create_task(limiter.acquire())  # queued behind it on the lock
    await asyncio.sleep(0.05)
    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter
    # The queued acquirer moves up and takes the slot the cancelled one would have used.
    granted_at = await asyncio.wait_for(queued, timeout=1.0)
    assert limiter.stats.granted == 3
    assert limiter.in_window() <= 2
    assert granted_at > 0


async def test_real_clock_burst_respects_window() -> None:
    """Real time with time.monotonic(): a burst of 25 with a 10 per 0.3s limit spreads over 3 windows."""
    limiter = SlidingWindowRateLimiter(10, 0.3)
    grants = await asyncio.gather(*(limiter.acquire() for _ in range(25)))
    grants = sorted(grants)
    assert_window_invariant(grants, 10, 0.3)
    assert grants[-1] - grants[0] >= 0.6


async def test_closed_limiter_rejects_acquire() -> None:
    limiter = SlidingWindowRateLimiter(1, 1.0, VirtualClock())
    limiter.close()
    with pytest.raises(RateLimiterClosedError):
        await limiter.acquire()


@pytest.mark.parametrize(("limit", "window"), [(0, 1.0), (-1, 1.0), (10, 0.0), (10, -1.0)])
def test_invalid_parameters(limit: int, window: float) -> None:
    with pytest.raises(ValueError):
        SlidingWindowRateLimiter(limit, window)


def test_max_in_rolling_window_helper() -> None:
    assert max_in_rolling_window([], 1.0) == 0
    assert max_in_rolling_window([0.0] * 10 + [1.0] * 10, 1.0) == 10  # half-open windows
    assert max_in_rolling_window([0.0] * 10 + [0.999], 1.0) == 11
    assert max_in_rolling_window([0.5, 0.0, 1.4, 0.9], 1.0) == 3
