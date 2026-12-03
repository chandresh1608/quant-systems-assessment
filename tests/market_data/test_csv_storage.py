"""Candle CSV persistence."""

from __future__ import annotations

import csv
from datetime import timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from market_data.csv_storage import CANDLE_HEADER, CandleCSVStorage, CSVStorageError
from market_data.models import Candle
from tests.market_data.conftest import BASE


def candle(instrument: str = "INFY", minute: int = 0, close: str = "101") -> Candle:
    return Candle(
        instrument=instrument,
        start=BASE + timedelta(minutes=minute),
        open=Decimal("100"),
        high=Decimal("105.5"),
        low=Decimal("99.95"),
        close=Decimal(close),
        volume=42,
        tick_count=3,
    )


def read(path: Path) -> list[list[str]]:
    with path.open(newline="", encoding="utf-8") as handle:
        return list(csv.reader(handle))


async def test_creates_directories_and_writes_header_once(tmp_path: Path) -> None:
    path = tmp_path / "nested" / "candles" / "ohlc_candles.csv"
    storage = CandleCSVStorage(path)
    await storage.start()
    assert path.parent.is_dir()
    assert await storage.save([candle("INFY", 0)]) == 1
    assert await storage.save([candle("TCS", 0), candle("INFY", 1)]) == 2
    await storage.close()

    rows = read(path)
    assert rows[0] == list(CANDLE_HEADER)
    assert rows[1] == ["INFY", "2026-11-17T09:15:00.000Z", "100", "105.5", "99.95", "101", "42"]
    assert len(rows) == 4
    assert sum(1 for r in rows if r == list(CANDLE_HEADER)) == 1


async def test_duplicates_skipped_within_and_across_batches(tmp_path: Path) -> None:
    storage = CandleCSVStorage(tmp_path / "c.csv")
    await storage.save([candle(), candle()])
    await storage.save([candle()])
    assert storage.rows_written == 1
    assert storage.duplicates_skipped == 2
    assert len(read(tmp_path / "c.csv")) == 2


async def test_restart_appends_without_duplicating_header_or_rows(tmp_path: Path) -> None:
    path = tmp_path / "c.csv"
    first = CandleCSVStorage(path)
    await first.save([candle("INFY", 0)])
    await first.close()

    second = CandleCSVStorage(path)
    await second.start()
    await second.save([candle("INFY", 0), candle("INFY", 1)])  # minute 0 was already persisted
    await second.close()

    rows = read(path)
    assert rows[0] == list(CANDLE_HEADER)
    assert [r[1] for r in rows[1:]] == ["2026-11-17T09:15:00.000Z", "2026-11-17T09:16:00.000Z"]


async def test_failed_write_is_retained_and_retried(tmp_path: Path) -> None:
    path = tmp_path / "blocked" / "c.csv"
    path.parent.mkdir()
    path.mkdir()  # a directory where the file should be: opening it for append fails
    storage = CandleCSVStorage(path)
    storage._started = True  # skip loading existing rows: the "file" is a directory
    assert await storage.save([candle()]) == 0
    assert storage.pending_count == 1
    assert storage.write_failures == 1

    path.rmdir()  # the problem goes away...
    assert await storage.save([]) == 1  # ...and the pending candle is written on the next save
    assert storage.pending_count == 0
    assert len(read(path)) == 2


async def test_incompatible_existing_file_is_rejected(tmp_path: Path) -> None:
    path = tmp_path / "c.csv"
    path.write_text("foo,bar\n1,2\n", encoding="utf-8")
    with pytest.raises(CSVStorageError):
        await CandleCSVStorage(path).start()


async def test_torn_last_line_is_repaired(tmp_path: Path) -> None:
    path = tmp_path / "c.csv"
    storage = CandleCSVStorage(path)
    await storage.save([candle("INFY", 0)])
    with path.open("a", encoding="utf-8", newline="") as handle:
        handle.write("TCS,2026-11-17T09:15")  # simulated crash in the middle of a row
    await storage.save([candle("WIPRO", 0)])
    rows = read(path)
    assert rows[-1][0] == "WIPRO"
    assert len(rows[-1]) == len(CANDLE_HEADER)
