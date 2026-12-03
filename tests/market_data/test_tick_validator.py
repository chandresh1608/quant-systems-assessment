"""Tick parsing and validation."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from decimal import Decimal

import pytest

from market_data.tick_validator import TickValidationError, TickValidator


@pytest.fixture
def validator() -> TickValidator:
    return TickValidator()


def message(**overrides: object) -> str:
    payload: dict[str, object] = {
        "instrument": "INFY",
        "timestamp": "2026-11-17T09:15:00.125Z",
        "ltp": 25999.50,
        "ltq": 25,
    }
    payload.update(overrides)
    return json.dumps(payload)


def test_parses_valid_tick(validator: TickValidator) -> None:
    tick = validator.parse(message())
    assert tick.instrument == "INFY"
    assert tick.timestamp == datetime(2026, 11, 17, 9, 15, 0, 125000, tzinfo=UTC)
    assert tick.ltp == Decimal("25999.5")
    assert isinstance(tick.ltp, Decimal)
    assert tick.ltq == 25


def test_price_is_parsed_exactly_without_float_rounding(validator: TickValidator) -> None:
    tick = validator.parse('{"instrument":"TCS","timestamp":"2026-11-17T09:15:00Z","ltp":0.1,"ltq":1}')
    assert tick.ltp == Decimal("0.1")


def test_integer_price_and_bytes_payload_are_accepted(validator: TickValidator) -> None:
    tick = validator.parse(message(ltp=1500).encode("utf-8"))
    assert tick.ltp == Decimal(1500)


def test_offset_timestamp_is_normalised_to_utc(validator: TickValidator) -> None:
    tick = validator.parse(message(timestamp="2026-11-17T14:45:00.125+05:30"))
    assert tick.timestamp == datetime(2026, 11, 17, 9, 15, 0, 125000, tzinfo=UTC)
    assert tick.timestamp.tzinfo is UTC


def test_instrument_whitespace_is_stripped_and_extra_fields_ignored(validator: TickValidator) -> None:
    tick = validator.parse(message(instrument="  WIPRO ", exchange="NSE"))
    assert tick.instrument == "WIPRO"


@pytest.mark.parametrize("symbol", ["INFY", "TCS", "RELIANCE", "WIPRO"])
def test_multiple_instruments_supported(validator: TickValidator, symbol: str) -> None:
    assert validator.parse(message(instrument=symbol)).instrument == symbol


@pytest.mark.parametrize(
    ("raw", "reason_fragment"),
    [
        ("not json at all", "invalid JSON"),
        ("[1, 2, 3]", "JSON object"),
        ('"INFY"', "JSON object"),
        (json.dumps({"instrument": "INFY", "ltp": 1.0, "ltq": 1}), "missing field"),
        (message(instrument=""), "instrument must not be empty"),
        (message(instrument="   "), "instrument must not be empty"),
        (message(instrument=123), "instrument must be a string"),
        (message(instrument="X" * 33), "longer than"),
        (message(timestamp="17/11/2026 09:15"), "ISO-8601"),
        (message(timestamp=""), "ISO-8601"),
        (message(timestamp=1731834900), "ISO-8601"),
        (message(timestamp="2026-11-17T09:15:00.125"), "timezone"),
        (message(ltp=0), "positive"),
        (message(ltp=-1.5), "positive"),
        (message(ltp="100.5"), "ltp must be a number"),
        (message(ltp=True), "ltp must be a number"),
        (message(ltp=None), "ltp must be a number"),
        ('{"instrument":"INFY","timestamp":"2026-11-17T09:15:00Z","ltp":NaN,"ltq":1}', "non-finite"),
        ('{"instrument":"INFY","timestamp":"2026-11-17T09:15:00Z","ltp":Infinity,"ltq":1}', "non-finite"),
        (message(ltq=0), "positive integer"),
        (message(ltq=-3), "positive integer"),
        (message(ltq=2.5), "integer"),
        (message(ltq=25.0), "integer"),
        (message(ltq="25"), "integer"),
        (message(ltq=True), "integer"),
    ],
)
def test_invalid_ticks_are_rejected(validator: TickValidator, raw: str, reason_fragment: str) -> None:
    with pytest.raises(TickValidationError) as excinfo:
        validator.parse(raw)
    assert reason_fragment in excinfo.value.reason


def test_invalid_utf8_bytes_rejected(validator: TickValidator) -> None:
    with pytest.raises(TickValidationError):
        validator.parse(b"\xff\xfe\x00garbage")


def test_validate_accepts_decoded_mapping(validator: TickValidator) -> None:
    tick = validator.validate(
        {"instrument": "TCS", "timestamp": "2026-11-17T09:15:00Z", "ltp": Decimal("3500.05"), "ltq": 7}
    )
    assert (tick.instrument, tick.ltp, tick.ltq) == ("TCS", Decimal("3500.05"), 7)
