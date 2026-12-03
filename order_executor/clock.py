"""Clock abstraction for the rate limiter, dispatcher and simulated exchange.

Rate-limit decisions use a *monotonic* clock (``time.monotonic``), which never
jumps when NTP or the user changes the wall clock. UTC timestamps for the
audit CSV are derived from the same monotonic reading through a fixed anchor:
``utc = anchor_utc + (t - anchor_monotonic)``. As a result, the gaps between CSV
timestamps are exactly the gaps the limiter enforced.

:class:`VirtualClock` is a deterministic clock whose ``sleep`` advances time
instantly. Tests use it to check the limiter over thousands of simulated
seconds without waiting in real time.
"""

from __future__ import annotations

import asyncio
import time
from datetime import UTC, datetime, timedelta
from typing import Protocol


class Clock(Protocol):
    """What the limiter, dispatcher and exchange need from a clock."""

    def monotonic(self) -> float:
        """Seconds from an arbitrary but fixed origin. Never goes backwards."""
        ...

    async def sleep(self, seconds: float) -> None:
        """Suspend the calling task for ``seconds``."""
        ...

    def utc_from_monotonic(self, t: float) -> datetime:
        """Map a reading from :meth:`monotonic` to a UTC-aware datetime."""
        ...


class SystemClock:
    """Real time: ``time.monotonic`` and ``asyncio.sleep``."""

    def __init__(self) -> None:
        self._anchor_monotonic = time.monotonic()
        self._anchor_utc = datetime.now(UTC)

    def monotonic(self) -> float:
        return time.monotonic()

    async def sleep(self, seconds: float) -> None:
        await asyncio.sleep(seconds)

    def utc_from_monotonic(self, t: float) -> datetime:
        return self._anchor_utc + timedelta(seconds=t - self._anchor_monotonic)


class VirtualClock:
    """Deterministic simulated clock. ``sleep`` advances time without waiting.

    It is meant for components where only one task sleeps at a time. That holds
    for the rate limiter, which sleeps only while holding its lock. Each
    ``sleep`` still yields to the event loop once, so other tasks get to run as
    they would with a real clock.
    """

    def __init__(self, start: float = 1_000.0, anchor_utc: datetime | None = None) -> None:
        self._start = start
        self._now = start
        self._anchor_utc = anchor_utc or datetime(2026, 11, 17, 9, 15, tzinfo=UTC)
        self.sleeps: list[float] = []

    def monotonic(self) -> float:
        return self._now

    def advance(self, seconds: float) -> None:
        """Move time forward by ``seconds`` without yielding."""
        if seconds < 0:
            raise ValueError("cannot move a monotonic clock backwards")
        self._now += seconds

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.advance(max(0.0, seconds))
        await asyncio.sleep(0)

    def utc_from_monotonic(self, t: float) -> datetime:
        return self._anchor_utc + timedelta(seconds=t - self._start)
