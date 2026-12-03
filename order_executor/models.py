"""Domain models for the order executor."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from enum import StrEnum
from typing import Any


class OrderAction(StrEnum):
    """The three exchange-bound actions. They all count against one shared rate limit."""

    PLACE = "PLACE"
    MODIFY = "MODIFY"
    CANCEL = "CANCEL"


class ExecutionStatus(StrEnum):
    """Final outcome of an order action as reported to the producer."""

    ACCEPTED = "ACCEPTED"
    """PLACE acknowledged by the exchange."""
    MODIFIED = "MODIFIED"
    """MODIFY acknowledged by the exchange."""
    CANCELLED = "CANCELLED"
    """CANCEL acknowledged by the exchange."""
    REJECTED = "REJECTED"
    """Refused, either locally (validation, shutdown) or by the exchange (e.g. unknown order)."""
    FAILED = "FAILED"
    """The exchange call raised an error or timed out."""


class InvalidOrderError(ValueError):
    """Raised when an order request does not pass validation."""


def _decimal(value: Any, field_name: str) -> Decimal:
    if isinstance(value, bool):
        raise InvalidOrderError(f"{field_name} must be numeric")
    try:
        result = value if isinstance(value, Decimal) else Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        raise InvalidOrderError(f"{field_name} must be numeric") from exc
    if not result.is_finite():
        raise InvalidOrderError(f"{field_name} must be finite")
    return result


@dataclass(frozen=True, slots=True)
class OrderRequest:
    """One order action submitted by a producer.

    Field rules per action:

    * ``PLACE``:  ``order_id``, ``instrument``, ``quantity > 0`` and ``price > 0`` are required.
    * ``MODIFY``: ``order_id`` and at least one of ``quantity``/``price`` (each > 0) are required.
    * ``CANCEL``: only ``order_id`` is required.
    """

    action: OrderAction
    order_id: str
    instrument: str | None = None
    quantity: int | None = None
    price: Decimal | None = None

    def validate(self) -> None:
        """Raise :class:`InvalidOrderError` if this request breaks the rules for its action."""
        if not isinstance(self.action, OrderAction):
            raise InvalidOrderError(f"unknown action {self.action!r}")
        if not isinstance(self.order_id, str) or not self.order_id.strip():
            raise InvalidOrderError("order_id must be a non-empty string")
        if self.quantity is not None and (
            isinstance(self.quantity, bool) or not isinstance(self.quantity, int) or self.quantity <= 0
        ):
            raise InvalidOrderError("quantity must be a positive integer")
        if self.price is not None and (not isinstance(self.price, Decimal) or self.price <= 0):
            raise InvalidOrderError("price must be a positive number")
        if self.action is OrderAction.PLACE:
            if not self.instrument or not self.instrument.strip():
                raise InvalidOrderError("PLACE requires an instrument")
            if self.quantity is None or self.price is None:
                raise InvalidOrderError("PLACE requires quantity and price")
        elif self.action is OrderAction.MODIFY:
            if self.quantity is None and self.price is None:
                raise InvalidOrderError("MODIFY requires a new quantity and/or price")

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> OrderRequest:
        """Build and validate a request from a dict such as
        ``{"action": "PLACE", "order_id": "ORD001", "instrument": "INFY", "quantity": 10, "price": 1500}``."""
        try:
            action = OrderAction(str(payload.get("action", "")).upper())
        except ValueError as exc:
            raise InvalidOrderError(f"unknown action {payload.get('action')!r}") from exc
        quantity = payload.get("quantity")
        price = payload.get("price")
        if quantity is not None and (isinstance(quantity, bool) or not isinstance(quantity, int)):
            raise InvalidOrderError("quantity must be a positive integer")
        request = cls(
            action=action,
            order_id=str(payload.get("order_id", "")).strip(),
            instrument=(str(payload["instrument"]).strip() if payload.get("instrument") is not None else None),
            quantity=quantity,
            price=None if price is None else _decimal(price, "price"),
        )
        request.validate()
        return request


@dataclass(frozen=True, slots=True)
class ExchangeResponse:
    """What the (simulated) exchange returns for one dispatched action."""

    status: ExecutionStatus
    message: str
    dispatched_at_utc: datetime


@dataclass(frozen=True, slots=True)
class ExecutionResult:
    """Outcome handed back to the producer that submitted the request."""

    request: OrderRequest
    status: ExecutionStatus
    message: str
    sequence: int | None
    """FIFO acceptance number from the order queue. ``None`` if rejected before being queued."""
    dispatched: bool
    """True if the action was sent to the exchange (and used a rate-limit slot)."""
    dispatched_at_utc: datetime | None = None

    @property
    def ok(self) -> bool:
        """True if the exchange acknowledged the action."""
        return self.status in (ExecutionStatus.ACCEPTED, ExecutionStatus.MODIFIED, ExecutionStatus.CANCELLED)

    @classmethod
    def rejected(cls, request: OrderRequest, message: str, sequence: int | None = None) -> ExecutionResult:
        """A local rejection: the action was never dispatched."""
        return cls(request, ExecutionStatus.REJECTED, message, sequence, dispatched=False)


def utc_now() -> datetime:
    """Current UTC time, timezone-aware."""
    return datetime.now(UTC)
