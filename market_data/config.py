"""Configuration for the market data module.

All tunables live here as frozen dataclasses. Paths are built from the project
root with :mod:`pathlib`, so nothing depends on a particular machine. The data
and log directories can be moved with the ``QSA_DATA_DIR`` and ``QSA_LOG_DIR``
environment variables.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from datetime import timedelta
from decimal import Decimal
from enum import StrEnum
from pathlib import Path

PROJECT_ROOT: Path = Path(__file__).resolve().parent.parent
DATA_DIR: Path = Path(os.environ.get("QSA_DATA_DIR", PROJECT_ROOT / "data"))
LOG_DIR: Path = Path(os.environ.get("QSA_LOG_DIR", PROJECT_ROOT / "logs"))
CANDLES_CSV_PATH: Path = DATA_DIR / "candles" / "ohlc_candles.csv"

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8765


def _default_instruments() -> dict[str, Decimal]:
    """Starting prices for the simulated instruments."""
    return {
        "INFY": Decimal("1500.00"),
        "TCS": Decimal("3500.00"),
        "RELIANCE": Decimal("2500.00"),
        "WIPRO": Decimal("450.00"),
    }


class OverflowPolicy(StrEnum):
    """What a strategy's queue does when it is full and a new tick arrives."""

    DROP_OLDEST = "drop_oldest"
    """Evict the oldest queued tick and enqueue the new one. Keeps the freshest data (default)."""

    DROP_NEWEST = "drop_newest"
    """Discard the incoming tick and keep the queued backlog unchanged."""


@dataclass(frozen=True, slots=True)
class PublisherConfig:
    """Settings for the local simulated market data publisher."""

    host: str = DEFAULT_HOST
    port: int = DEFAULT_PORT
    instruments: dict[str, Decimal] = field(default_factory=_default_instruments)
    tick_interval_s: float = 0.1
    """Delay between two published ticks (any instrument)."""
    tick_size: Decimal = Decimal("0.05")
    volatility: float = 0.0005
    """Standard deviation of the per-tick relative price move."""
    max_quantity: int = 500
    malformed_ratio: float = 0.01
    """Share of messages deliberately corrupted, to exercise client validation."""
    duplicate_ratio: float = 0.01
    """Share of ticks sent twice, to exercise duplicate handling."""
    out_of_order_ratio: float = 0.02
    """Share of ticks held back and sent after a later tick, to exercise reordering."""
    seed: int | None = None


@dataclass(frozen=True, slots=True)
class ReconnectConfig:
    """Exponential backoff settings for client reconnection."""

    initial_delay_s: float = 0.5
    max_delay_s: float = 30.0
    multiplier: float = 2.0
    jitter_ratio: float = 0.1
    """Randomises each delay by +/- this fraction so many clients do not reconnect in lockstep."""
    max_attempts: int | None = None
    """Consecutive failed attempts before giving up. ``None`` retries forever."""


@dataclass(frozen=True, slots=True)
class ConsumerConfig:
    """Settings for the consuming pipeline: client, strategies, aggregation and storage."""

    url: str = f"ws://{DEFAULT_HOST}:{DEFAULT_PORT}"
    reconnect: ReconnectConfig = field(default_factory=ReconnectConfig)
    open_timeout_s: float = 5.0
    ping_interval_s: float | None = 20.0
    ping_timeout_s: float | None = 20.0
    max_message_bytes: int = 64 * 1024

    strategy_queue_size: int = 1_000
    overflow_policy: OverflowPolicy = OverflowPolicy.DROP_OLDEST
    strategy_drain_timeout_s: float = 2.0

    candle_interval: timedelta = timedelta(minutes=1)
    allowed_lateness: timedelta = timedelta(seconds=2)
    """How long, in exchange time, a candle stays open after its end so late ticks can still join it."""
    idle_finalise_grace: timedelta | None = timedelta(seconds=3)
    """Wall-clock grace after ``end + allowed_lateness`` before closing candles of instruments that
    have gone quiet. ``None`` turns this off; candles then close only when newer ticks arrive or at shutdown."""
    idle_check_interval_s: float = 1.0

    candles_csv_path: Path = CANDLES_CSV_PATH
