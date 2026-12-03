"""Shared helpers for market data tests."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

from market_data.models import Tick

BASE = datetime(2026, 11, 17, 9, 15, tzinfo=UTC)


def make_tick(
    instrument: str = "INFY",
    seconds: float = 0.0,
    ltp: str | int | float = "100",
    ltq: int = 1,
) -> Tick:
    """A tick ``seconds`` after 09:15:00 UTC on the test date."""
    return Tick(instrument, BASE + timedelta(seconds=seconds), Decimal(str(ltp)), ltq)
