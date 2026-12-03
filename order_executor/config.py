"""Configuration for the order executor module."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

PROJECT_ROOT: Path = Path(__file__).resolve().parent.parent
DATA_DIR: Path = Path(os.environ.get("QSA_DATA_DIR", PROJECT_ROOT / "data"))
LOG_DIR: Path = Path(os.environ.get("QSA_LOG_DIR", PROJECT_ROOT / "logs"))
EXECUTED_ORDERS_CSV_PATH: Path = DATA_DIR / "orders" / "executed_orders.csv"


@dataclass(frozen=True, slots=True)
class RateLimitConfig:
    """Exchange throttle: at most ``max_actions`` dispatches in any rolling ``window_s`` seconds."""

    max_actions: int = 10
    window_s: float = 1.0


@dataclass(frozen=True, slots=True)
class ExecutorConfig:
    """Settings for the trade order executor and its simulated exchange."""

    rate_limit: RateLimitConfig = RateLimitConfig()
    queue_maxsize: int = 10_000
    """Bound on accepted-but-not-yet-dispatched requests. When it is full, producers wait (backpressure)."""
    exchange_timeout_s: float = 5.0
    """Longest the dispatcher waits for one exchange response before reporting the action as FAILED."""
    shutdown_drain_timeout_s: float = 30.0
    """How long stop(drain=True) waits for queued actions to be dispatched before rejecting the rest."""
    executed_orders_csv_path: Path = EXECUTED_ORDERS_CSV_PATH
