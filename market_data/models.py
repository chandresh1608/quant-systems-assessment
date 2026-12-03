"""Domain models for the market data module."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal


def format_utc(ts: datetime) -> str:
    """Format a UTC-aware datetime as ISO-8601 with millisecond precision and a ``Z`` suffix."""
    if ts.tzinfo is None:
        raise ValueError("timestamp must be timezone-aware")
    return ts.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


@dataclass(frozen=True, slots=True)
class Tick:
    """A validated trade tick. ``timestamp`` is always UTC-aware and is the exchange's event time."""

    instrument: str
    timestamp: datetime
    ltp: Decimal
    """Last traded price."""
    ltq: int
    """Last traded quantity."""

    def to_message(self) -> dict[str, object]:
        """Return the JSON-serialisable wire representation."""
        return {
            "instrument": self.instrument,
            "timestamp": format_utc(self.timestamp),
            "ltp": float(self.ltp),
            "ltq": self.ltq,
        }


@dataclass(frozen=True, slots=True)
class Candle:
    """A finalised OHLC candle covering ``[start, start + interval)``."""

    instrument: str
    start: datetime
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: int
    tick_count: int

    @property
    def key(self) -> tuple[str, str]:
        """Identity used to de-duplicate persisted candles."""
        return self.instrument, format_utc(self.start)
