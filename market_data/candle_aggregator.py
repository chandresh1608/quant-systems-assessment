"""Event-time OHLC candle aggregation with an explicit lateness policy.

Policy
======

**Bucketing.** A tick belongs to the candle ``[floor(ts), floor(ts) + interval)``,
where ``ts`` is the *exchange* timestamp in UTC. The local processing time is
never used to choose a bucket. A tick at exactly ``09:16:00.000`` starts the
09:16 candle; ``09:15:59.999`` belongs to 09:15.

**Out-of-order ticks.** Each instrument has a *watermark*::

    watermark = max(exchange timestamp seen for the instrument) - allowed_lateness

A candle is open until ``watermark >= candle end``. Until then, any tick for it
is accepted, whatever order it arrives in. OHLC is defined by exchange time, not
arrival order:

* ``open``  is the price of the tick with the *earliest* timestamp. On a tie, the
  tick that arrived first wins.
* ``close`` is the price of the tick with the *latest* timestamp. On a tie, the
  tick that arrived last wins, i.e. the last accepted trade.
* ``high``, ``low`` and ``volume`` do not depend on order.

So a candle is correct no matter how ticks are reordered, as long as they
arrive within ``allowed_lateness``.

**Finalisation.** When the watermark passes a candle's end, the candle is
finalised and returned once, in chronological order per instrument. It is never
changed after that, which is why the CSV can be append-only. Callers may also
finalise based on a clock (:meth:`CandleAggregator.finalise_until`), so an
instrument that stops trading does not keep its last candle open forever, and
:meth:`CandleAggregator.flush` closes everything at shutdown.

**Late ticks** (their bucket is already final) are *rejected*. They are
counted, logged and not applied. Reopening a published candle would silently
make already-persisted OHLC wrong. Making ``allowed_lateness`` larger is the
knob for feeds with more reordering.

**Duplicates.** A tick that matches an earlier tick in the same open candle on
``(timestamp, ltp, ltq)`` is treated as a retransmission and ignored. Two
genuinely different trades with identical timestamp, price and quantity cannot
be told apart without a trade id; see the README's known limitations. A
duplicate of a tick whose candle is already final is counted as late.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from enum import StrEnum

from market_data.models import Candle, Tick, format_utc

logger = logging.getLogger(__name__)

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


class TickDisposition(StrEnum):
    """What the aggregator did with a tick."""

    ACCEPTED = "accepted"
    DUPLICATE = "duplicate"
    LATE = "late"


@dataclass(frozen=True, slots=True)
class AggregationResult:
    """Result of :meth:`CandleAggregator.add`: what happened to the tick, plus any candles it finalised."""

    disposition: TickDisposition
    completed: list[Candle]


@dataclass(slots=True)
class AggregatorStats:
    """Counters for monitoring and tests."""

    accepted: int = 0
    duplicates: int = 0
    late: int = 0
    candles_finalised: int = 0


@dataclass(slots=True)
class _CandleBuilder:
    instrument: str
    start: datetime
    open: Decimal
    open_key: tuple[datetime, int]
    high: Decimal
    low: Decimal
    close: Decimal
    close_key: tuple[datetime, int]
    volume: int
    tick_count: int = 1
    seen: set[tuple[datetime, Decimal, int]] = field(default_factory=set)

    @classmethod
    def first(cls, tick: Tick, start: datetime, arrival: int) -> _CandleBuilder:
        key = (tick.timestamp, arrival)
        builder = cls(
            instrument=tick.instrument,
            start=start,
            open=tick.ltp,
            open_key=key,
            high=tick.ltp,
            low=tick.ltp,
            close=tick.ltp,
            close_key=key,
            volume=tick.ltq,
        )
        builder.seen.add((tick.timestamp, tick.ltp, tick.ltq))
        return builder

    def apply(self, tick: Tick, arrival: int) -> None:
        ts = tick.timestamp
        # Arrival numbers only grow, so comparing (timestamp, arrival) tuples gives
        # "earliest timestamp, first arrival wins" for open and
        # "latest timestamp, last arrival wins" for close.
        if (ts, arrival) < self.open_key:
            self.open, self.open_key = tick.ltp, (ts, arrival)
        if (ts, arrival) >= self.close_key:
            self.close, self.close_key = tick.ltp, (ts, arrival)
        self.high = max(self.high, tick.ltp)
        self.low = min(self.low, tick.ltp)
        self.volume += tick.ltq
        self.tick_count += 1
        self.seen.add((ts, tick.ltp, tick.ltq))

    def build(self) -> Candle:
        return Candle(
            instrument=self.instrument,
            start=self.start,
            open=self.open,
            high=self.high,
            low=self.low,
            close=self.close,
            volume=self.volume,
            tick_count=self.tick_count,
        )


@dataclass(slots=True)
class _InstrumentState:
    open_candles: dict[datetime, _CandleBuilder] = field(default_factory=dict)
    max_event_time: datetime | None = None
    finalised_until: datetime | None = None
    """Every bucket that starts before this time is final; ticks for those buckets are late."""


class CandleAggregator:
    """Builds OHLC candles per instrument from exchange timestamps. Not thread-safe; use from one event loop."""

    def __init__(
        self,
        interval: timedelta = timedelta(minutes=1),
        allowed_lateness: timedelta = timedelta(seconds=2),
    ) -> None:
        if interval <= timedelta(0):
            raise ValueError("interval must be positive")
        if allowed_lateness < timedelta(0):
            raise ValueError("allowed_lateness must be >= 0")
        self._interval = interval
        self._lateness = allowed_lateness
        self._states: dict[str, _InstrumentState] = {}
        self._arrivals = 0
        self.stats = AggregatorStats()

    @property
    def interval(self) -> timedelta:
        """Length of each candle."""
        return self._interval

    def bucket_start(self, ts: datetime) -> datetime:
        """Start of the bucket that ``ts`` falls in, aligned to the UTC epoch."""
        if ts.tzinfo is None:
            raise ValueError("timestamps must be timezone-aware")
        ts = ts.astimezone(UTC)
        return ts - (ts - _EPOCH) % self._interval

    def add(self, tick: Tick) -> AggregationResult:
        """Apply one tick. Returns what happened to it and the candles that became final as a result."""
        state = self._states.setdefault(tick.instrument, _InstrumentState())
        start = self.bucket_start(tick.timestamp)

        if state.finalised_until is not None and start < state.finalised_until:
            self.stats.late += 1
            logger.warning(
                "Late tick rejected: %s %s (candle %s already finalised)",
                tick.instrument,
                format_utc(tick.timestamp),
                format_utc(start),
            )
            return AggregationResult(TickDisposition.LATE, [])

        self._arrivals += 1
        builder = state.open_candles.get(start)
        if builder is None:
            state.open_candles[start] = _CandleBuilder.first(tick, start, self._arrivals)
        elif (tick.timestamp, tick.ltp, tick.ltq) in builder.seen:
            self.stats.duplicates += 1
            logger.debug("Duplicate tick ignored: %s", tick)
            return AggregationResult(TickDisposition.DUPLICATE, [])
        else:
            builder.apply(tick, self._arrivals)
        self.stats.accepted += 1

        if state.max_event_time is None or tick.timestamp > state.max_event_time:
            state.max_event_time = tick.timestamp
        completed = self._finalise(tick.instrument, state, state.max_event_time - self._lateness)
        return AggregationResult(TickDisposition.ACCEPTED, completed)

    def finalise_until(self, watermark: datetime) -> list[Candle]:
        """Finalise, for every instrument, the candles whose end is at or before ``watermark``.

        Used to close candles of instruments that have stopped ticking. The caller
        decides how to derive ``watermark`` from a clock (normally
        ``now - allowed_lateness - grace``). The watermark is absolute; this method
        does not subtract the lateness again.
        """
        if watermark.tzinfo is None:
            raise ValueError("watermark must be timezone-aware")
        completed: list[Candle] = []
        for instrument, state in self._states.items():
            completed.extend(self._finalise(instrument, state, watermark))
        return sorted(completed, key=lambda c: (c.start, c.instrument))

    def flush(self) -> list[Candle]:
        """Finalise every open candle, e.g. at shutdown. Later ticks for those buckets are rejected as late."""
        completed: list[Candle] = []
        for state in self._states.values():
            for start in sorted(state.open_candles):
                completed.append(state.open_candles[start].build())
                state.finalised_until = max(state.finalised_until or start, start + self._interval)
            state.open_candles.clear()
        self.stats.candles_finalised += len(completed)
        return sorted(completed, key=lambda c: (c.start, c.instrument))

    def open_candle_count(self) -> int:
        """Number of candles not yet finalised, across all instruments."""
        return sum(len(s.open_candles) for s in self._states.values())

    def _finalise(self, instrument: str, state: _InstrumentState, watermark: datetime) -> list[Candle]:
        # Buckets with end <= watermark are exactly those with start < floor(watermark).
        boundary = self.bucket_start(watermark)
        if state.finalised_until is not None and boundary <= state.finalised_until:
            return []
        state.finalised_until = boundary
        due = sorted(start for start in state.open_candles if start < boundary)
        completed = [state.open_candles.pop(start).build() for start in due]
        if completed:
            self.stats.candles_finalised += len(completed)
            logger.debug("Finalised %d candle(s) for %s", len(completed), instrument)
        return completed
