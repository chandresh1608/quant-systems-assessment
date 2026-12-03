"""Parse and validate raw tick messages.

The validator is the trust boundary between the network and the rest of the
pipeline. Anything it returns is a well-formed :class:`~market_data.models.Tick`.
Anything else raises :class:`TickValidationError`, which callers catch and
count. A malformed message never crashes the application.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import Any

from market_data.models import Tick

MAX_INSTRUMENT_LENGTH = 32
REQUIRED_FIELDS = ("instrument", "timestamp", "ltp", "ltq")


class TickValidationError(ValueError):
    """Raised when a message is not a valid tick. ``reason`` is a short, loggable description."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def _reject_constant(name: str) -> Any:
    raise TickValidationError(f"non-finite number {name!r} is not allowed")


class TickValidator:
    """Turns raw WebSocket payloads or decoded dicts into :class:`Tick` objects.

    Rules:

    * ``instrument``: a non-empty string (surrounding whitespace is stripped), at most 32 characters.
    * ``timestamp``: an ISO-8601 string with a timezone (``Z`` or an offset). It is
      converted to UTC. Naive timestamps are rejected because they are ambiguous.
    * ``ltp``: a finite number greater than zero, stored as :class:`~decimal.Decimal`.
      Prices are parsed as ``Decimal`` directly from the JSON text, so there is no
      binary floating-point rounding.
    * ``ltq``: a JSON integer greater than zero. Booleans and floats such as ``25.0``
      are rejected.

    Extra fields are ignored so the feed can add fields without breaking older clients.
    """

    def parse(self, raw: str | bytes) -> Tick:
        """Decode a raw JSON payload and validate it."""
        try:
            payload = json.loads(raw, parse_float=Decimal, parse_constant=_reject_constant)
        except TickValidationError:
            raise
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            raise TickValidationError(f"invalid JSON: {exc}") from exc
        if not isinstance(payload, Mapping):
            raise TickValidationError(f"expected a JSON object, got {type(payload).__name__}")
        return self.validate(payload)

    def validate(self, payload: Mapping[str, Any]) -> Tick:
        """Validate an already-decoded mapping."""
        missing = [name for name in REQUIRED_FIELDS if name not in payload]
        if missing:
            raise TickValidationError(f"missing field(s): {', '.join(missing)}")
        return Tick(
            instrument=self._instrument(payload["instrument"]),
            timestamp=self._timestamp(payload["timestamp"]),
            ltp=self._ltp(payload["ltp"]),
            ltq=self._ltq(payload["ltq"]),
        )

    @staticmethod
    def _instrument(value: Any) -> str:
        if not isinstance(value, str):
            raise TickValidationError("instrument must be a string")
        instrument = value.strip()
        if not instrument:
            raise TickValidationError("instrument must not be empty")
        if len(instrument) > MAX_INSTRUMENT_LENGTH:
            raise TickValidationError(f"instrument longer than {MAX_INSTRUMENT_LENGTH} characters")
        return instrument

    @staticmethod
    def _timestamp(value: Any) -> datetime:
        if not isinstance(value, str) or not value.strip():
            raise TickValidationError("timestamp must be a non-empty ISO-8601 string")
        try:
            parsed = datetime.fromisoformat(value.strip())
        except ValueError as exc:
            raise TickValidationError(f"timestamp is not valid ISO-8601: {value!r}") from exc
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            raise TickValidationError("timestamp must include a timezone (e.g. 'Z')")
        return parsed.astimezone(UTC)

    @staticmethod
    def _ltp(value: Any) -> Decimal:
        if isinstance(value, bool) or not isinstance(value, (int, Decimal, float)):
            raise TickValidationError("ltp must be a number")
        try:
            price = value if isinstance(value, Decimal) else Decimal(str(value))
        except InvalidOperation as exc:  # pragma: no cover - defensive
            raise TickValidationError("ltp is not a valid number") from exc
        if not price.is_finite():
            raise TickValidationError("ltp must be finite")
        if price <= 0:
            raise TickValidationError("ltp must be positive")
        return price

    @staticmethod
    def _ltq(value: Any) -> int:
        if isinstance(value, bool) or not isinstance(value, int):
            raise TickValidationError("ltq must be an integer")
        if value <= 0:
            raise TickValidationError("ltq must be a positive integer")
        return value
