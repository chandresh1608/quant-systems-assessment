"""In-process exchange simulator. It never connects to a real exchange.

It keeps a minimal order book (OPEN / CANCELLED per order id), applies
PLACE/MODIFY/CANCEL, and records every dispatched action to
``data/orders/executed_orders.csv`` together with its actual dispatch timestamp.

The simulator also *enforces* the throttle on its side, as a real exchange
would. It keeps its own rolling log of dispatch times, and any action that
would be the (N+1)-th within the window is rejected with
``RATE_LIMIT_EXCEEDED`` and counted in :attr:`SimulatedExchange.rate_limit_violations`.
This check is independent of the client-side limiter, so the tests can
confirm that nothing got past the limiter.
"""

from __future__ import annotations

import asyncio
import logging
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from enum import StrEnum
from pathlib import Path

from common.csv_io import append_rows
from order_executor.clock import Clock, SystemClock
from order_executor.models import ExchangeResponse, ExecutionStatus, OrderAction, OrderRequest

logger = logging.getLogger(__name__)

ORDER_HEADER: tuple[str, ...] = ("timestamp", "action", "order_id", "instrument", "quantity", "price", "status")


class ExchangeError(RuntimeError):
    """Raised when the exchange cannot process an action (outage, internal error...)."""


class OrderState(StrEnum):
    """Lifecycle state of an order in the simulated book."""

    OPEN = "OPEN"
    CANCELLED = "CANCELLED"


@dataclass(slots=True)
class BookEntry:
    """An order resting in the simulated book."""

    instrument: str
    quantity: int
    price: Decimal
    state: OrderState = OrderState.OPEN


@dataclass(frozen=True, slots=True)
class DispatchRecord:
    """One dispatched action, as written to the audit CSV."""

    dispatched_at_monotonic: float
    dispatched_at_utc: datetime
    action: OrderAction
    order_id: str
    instrument: str | None
    quantity: int | None
    price: Decimal | None
    status: str

    def to_row(self) -> list[str]:
        """CSV row in :data:`ORDER_HEADER` order."""
        return [
            self.dispatched_at_utc.isoformat(timespec="microseconds").replace("+00:00", "Z"),
            self.action.value,
            self.order_id,
            self.instrument or "",
            "" if self.quantity is None else str(self.quantity),
            "" if self.price is None else str(self.price),
            self.status,
        ]


FailureInjector = Callable[[OrderRequest], bool]
"""Returns True to make the exchange fail the given request (used to test error handling)."""


class SimulatedExchange:
    """Local stand-in for an exchange's order entry gateway."""

    def __init__(
        self,
        csv_path: Path | None,
        *,
        clock: Clock | None = None,
        latency_s: float = 0.0,
        failure_injector: FailureInjector | None = None,
        max_actions: int = 10,
        window_s: float = 1.0,
    ) -> None:
        self._csv_path = csv_path
        self._clock: Clock = clock or SystemClock()
        self._latency_s = latency_s
        self._failure_injector = failure_injector
        self._max_actions = max_actions
        self._window_s = window_s
        self._recent: deque[float] = deque()
        self._book: dict[str, BookEntry] = {}
        self._csv_lock = asyncio.Lock()
        self.records: list[DispatchRecord] = []
        self.rate_limit_violations = 0
        self.csv_write_failures = 0

    @property
    def book(self) -> dict[str, BookEntry]:
        """Read-only view of the simulated order book, for inspection and tests."""
        return dict(self._book)

    async def submit(self, request: OrderRequest, dispatched_at: float) -> ExchangeResponse:
        """Process one dispatched action. ``dispatched_at`` is the monotonic time the dispatcher sent it."""
        dispatched_utc = self._clock.utc_from_monotonic(dispatched_at)
        within_limit = self._register_dispatch(dispatched_at)

        if self._latency_s > 0:
            await self._clock.sleep(self._latency_s)

        if not within_limit:
            status, message = ExecutionStatus.REJECTED, "RATE_LIMIT_EXCEEDED"
            logger.error("Exchange throttle breached by %s %s", request.action, request.order_id)
        elif self._failure_injector is not None and self._failure_injector(request):
            await self._record(request, dispatched_at, dispatched_utc, ExecutionStatus.FAILED.value)
            raise ExchangeError(f"exchange error while processing {request.action} {request.order_id}")
        else:
            status, message = self._apply(request)

        await self._record(request, dispatched_at, dispatched_utc, status.value)
        return ExchangeResponse(status=status, message=message, dispatched_at_utc=dispatched_utc)

    async def close(self) -> None:
        """Wait for any in-flight CSV write to finish."""
        async with self._csv_lock:
            pass

    def _register_dispatch(self, t: float) -> bool:
        """Exchange-side rolling-window check. Returns False if this dispatch breaks the throttle."""
        while self._recent and t - self._recent[0] >= self._window_s:
            self._recent.popleft()
        self._recent.append(t)
        if len(self._recent) > self._max_actions:
            self.rate_limit_violations += 1
            return False
        return True

    def _apply(self, request: OrderRequest) -> tuple[ExecutionStatus, str]:
        # Synchronous on purpose: the book is read and updated with no await in between,
        # so concurrent submissions cannot interleave here.
        entry = self._book.get(request.order_id)
        if request.action is OrderAction.PLACE:
            if entry is not None:
                return ExecutionStatus.REJECTED, "duplicate order_id"
            assert request.instrument and request.quantity and request.price
            self._book[request.order_id] = BookEntry(request.instrument, request.quantity, request.price)
            return ExecutionStatus.ACCEPTED, "order placed"
        if entry is None:
            return ExecutionStatus.REJECTED, "unknown order_id"
        if entry.state is not OrderState.OPEN:
            return ExecutionStatus.REJECTED, f"order is {entry.state.value}"
        if request.action is OrderAction.MODIFY:
            if request.quantity is not None:
                entry.quantity = request.quantity
            if request.price is not None:
                entry.price = request.price
            return ExecutionStatus.MODIFIED, "order modified"
        entry.state = OrderState.CANCELLED
        return ExecutionStatus.CANCELLED, "order cancelled"

    async def _record(self, request: OrderRequest, t: float, utc: datetime, status: str) -> None:
        entry = self._book.get(request.order_id)
        record = DispatchRecord(
            dispatched_at_monotonic=t,
            dispatched_at_utc=utc,
            action=request.action,
            order_id=request.order_id,
            instrument=request.instrument or (entry.instrument if entry else None),
            quantity=request.quantity if request.quantity is not None else (entry.quantity if entry else None),
            price=request.price if request.price is not None else (entry.price if entry else None),
            status=status,
        )
        self.records.append(record)
        if self._csv_path is None:
            return
        async with self._csv_lock:
            try:
                await asyncio.to_thread(append_rows, self._csv_path, ORDER_HEADER, [record.to_row()])
            except OSError as exc:
                # The action has already reached the exchange. A local audit-log failure must not
                # turn it into an error for the producer, so log it loudly and carry on.
                self.csv_write_failures += 1
                logger.error("Failed to record %s %s to %s: %s", request.action, request.order_id, self._csv_path, exc)
