"""Strict sliding-window (rolling-log) rate limiter.

Algorithm
=========

The limiter keeps a deque with the monotonic grant time of each of the last
``max_actions`` dispatches. To acquire a slot:

1. Read ``now`` from the monotonic clock.
2. Evict grants that have left the window, i.e. those with ``now - t >= window``.
3. If fewer than ``max_actions`` grants remain, record ``now`` and grant the slot.
4. Otherwise sleep until the oldest grant leaves the window
   (``oldest + window - now`` seconds), then go back to step 1.

The sleep lasts exactly as long as needed (there is no polling with
``sleep(0.1)``). After waking, the limiter re-checks, because event loop timers
may fire slightly early.

Guarantee and boundary condition
================================

A grant at time ``t`` occupies the half-open interval ``[t, t + window)``. The
limiter enforces the invariant::

    for all i:  grant[i + max_actions] - grant[i] >= window

which is equivalent to: *every half-open window ``[s, s + window)`` contains at
most ``max_actions`` grants*. A grant exactly ``window`` seconds after an
earlier one is allowed, because the earlier one has just left the window. With
the defaults (10 per 1.0 s), grants at ``t=0.0 x10`` and ``t=1.0 x10`` are
legal, while an 11th grant at ``t=0.9999`` is not.

Concurrency
===========

* All state changes happen in one event loop between ``await`` points, inside
  an :class:`asyncio.Lock`. Two coroutines therefore cannot both see a free slot
  and both take it (no check-then-act race).
* The lock is held *while sleeping* for the next slot. Other callers queue on
  the lock, and ``asyncio.Lock`` wakes waiters in FIFO order, so slots are
  granted strictly in the order ``acquire`` was called.
* Cancellation is safe. A caller cancelled while waiting on the lock or
  sleeping leaves without recording a grant, and the ``async with`` releases the
  lock, so the next waiter goes on. A slot is recorded only at the moment
  ``acquire`` returns.
* The limiter is not thread-safe. Every user must run on the same event loop,
  which is what the single dispatcher design guarantees.
"""

from __future__ import annotations

import asyncio
import logging
from collections import deque
from collections.abc import Iterable, Sequence
from dataclasses import dataclass

from order_executor.clock import Clock, SystemClock

logger = logging.getLogger(__name__)

_MIN_SLEEP_S = 1e-6
"""Smallest sleep. Guarantees progress when float rounding leaves a remaining wait of ~0."""


class RateLimiterClosedError(RuntimeError):
    """Raised by :meth:`SlidingWindowRateLimiter.acquire` after :meth:`~SlidingWindowRateLimiter.close`."""


@dataclass(slots=True)
class RateLimiterStats:
    """Counters for monitoring and tests."""

    granted: int = 0
    throttled: int = 0
    """Grants that had to wait for a slot at least once."""
    total_wait_s: float = 0.0


class SlidingWindowRateLimiter:
    """Allows at most ``max_actions`` grants in any rolling ``window_s`` second window."""

    def __init__(self, max_actions: int = 10, window_s: float = 1.0, clock: Clock | None = None) -> None:
        if max_actions <= 0:
            raise ValueError("max_actions must be positive")
        if window_s <= 0:
            raise ValueError("window_s must be positive")
        self._max = max_actions
        self._window = window_s
        self._clock: Clock = clock or SystemClock()
        self._grants: deque[float] = deque()
        self._lock = asyncio.Lock()
        self._closed = False
        self.stats = RateLimiterStats()

    @property
    def max_actions(self) -> int:
        """Maximum grants per window."""
        return self._max

    @property
    def window_s(self) -> float:
        """Window length in seconds."""
        return self._window

    @property
    def clock(self) -> Clock:
        """The clock used for every rate-limit decision."""
        return self._clock

    def in_window(self) -> int:
        """Grants inside the current rolling window."""
        self._evict(self._clock.monotonic())
        return len(self._grants)

    async def acquire(self) -> float:
        """Wait for a slot, then return the monotonic time at which it was granted.

        The returned value is the dispatch time. The caller must send the
        action right away, without awaiting anything in between.
        """
        if self._closed:
            raise RateLimiterClosedError("rate limiter is closed")
        async with self._lock:
            requested_at = self._clock.monotonic()
            waited = False
            while True:
                if self._closed:
                    raise RateLimiterClosedError("rate limiter is closed")
                now = self._clock.monotonic()
                self._evict(now)
                if len(self._grants) < self._max:
                    self._grants.append(now)
                    self.stats.granted += 1
                    if waited:
                        self.stats.throttled += 1
                        self.stats.total_wait_s += now - requested_at
                    return now
                waited = True
                wait = self._grants[0] + self._window - now
                await self._clock.sleep(max(wait, _MIN_SLEEP_S))

    def close(self) -> None:
        """Reject future acquisitions. A waiter that is already sleeping fails when it next checks (or when cancelled)."""
        self._closed = True

    def _evict(self, now: float) -> None:
        grants = self._grants
        while grants and now - grants[0] >= self._window:
            grants.popleft()


def max_in_rolling_window(timestamps: Iterable[float], window_s: float) -> int:
    """Largest number of ``timestamps`` that fall in any half-open window ``[s, s + window_s)``.

    It is a two-pointer sweep over the sorted times, O(n log n). The tests and
    the demo summary use it to check the limiter independently.
    """
    ordered: Sequence[float] = sorted(timestamps)
    best = 0
    left = 0
    for right, t in enumerate(ordered):
        while t - ordered[left] >= window_s:
            left += 1
        best = max(best, right - left + 1)
    return best
