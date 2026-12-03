"""Sample strategies that consume the shared tick stream."""

from __future__ import annotations

import logging
from collections.abc import Iterable
from decimal import Decimal

from market_data.models import Tick, format_utc
from market_data.strategy_manager import Strategy


class LoggingStrategy(Strategy):
    """Logs each received tick and keeps a little state (count, last price) per instrument.

    It stands in for a real trading strategy and shows that each strategy gets
    only the instruments it subscribed to.
    """

    def __init__(self, name: str, instruments: Iterable[str] | None = None, *, log_every: int = 1) -> None:
        super().__init__(name, instruments)
        if log_every <= 0:
            raise ValueError("log_every must be positive")
        self._log_every = log_every
        self._logger = logging.getLogger(f"strategy.{name}")
        self.tick_count = 0
        self.last_price: dict[str, Decimal] = {}
        self.received: list[Tick] = []
        """The most recent ticks seen (capped), for inspection and tests."""
        self._history_limit = 10_000

    async def on_start(self) -> None:
        subscribed = "ALL" if self.instruments is None else ",".join(sorted(self.instruments))
        self._logger.info("Strategy started; subscribed to %s", subscribed)

    async def on_tick(self, tick: Tick) -> None:
        self.tick_count += 1
        previous = self.last_price.get(tick.instrument)
        self.last_price[tick.instrument] = tick.ltp
        if len(self.received) < self._history_limit:
            self.received.append(tick)
        if self.tick_count % self._log_every == 0:
            change = "" if previous is None else f" ({tick.ltp - previous:+})"
            self._logger.info(
                "#%d %s %s ltp=%s%s ltq=%d",
                self.tick_count,
                tick.instrument,
                format_utc(tick.timestamp),
                tick.ltp,
                change,
                tick.ltq,
            )

    async def on_stop(self) -> None:
        self._logger.info("Strategy stopped after %d ticks", self.tick_count)


def default_strategies() -> list[Strategy]:
    """The two demo strategies the assignment asks for: one on INFY and one on TCS."""
    return [
        LoggingStrategy("INFY-Strategy", {"INFY"}),
        LoggingStrategy("TCS-Strategy", {"TCS"}),
    ]
