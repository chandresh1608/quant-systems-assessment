"""Append-only CSV persistence for completed candles.

Storage knows only about :class:`~market_data.models.Candle` and nothing about
aggregation. File I/O runs in a worker thread so the event loop never blocks
on disk. Writes are serialised by an :class:`asyncio.Lock`.

Guarantees:

* The parent directory is created on demand, and the header is written only when the file is new.
* A candle is never written twice. The ``(instrument, timestamp)`` keys already
  in the file are loaded at start-up, so a restart does not duplicate rows either.
* If a write fails (disk full, file locked by another program, ...), the batch
  stays in a pending buffer and is retried on the next :meth:`CandleCSVStorage.save`
  and at :meth:`CandleCSVStorage.close`. Candles are not lost because of a
  temporary error.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Iterable
from pathlib import Path

from common.csv_io import CSVSchemaError, append_rows, read_rows
from market_data.models import Candle, format_utc

logger = logging.getLogger(__name__)

CANDLE_HEADER: tuple[str, ...] = ("instrument", "timestamp", "open", "high", "low", "close", "volume")


class CSVStorageError(RuntimeError):
    """Raised for storage errors that retrying will not fix (e.g. the file has an incompatible schema)."""


def candle_to_row(candle: Candle) -> list[str]:
    """Convert a candle to a CSV row in :data:`CANDLE_HEADER` order."""
    return [
        candle.instrument,
        format_utc(candle.start),
        str(candle.open),
        str(candle.high),
        str(candle.low),
        str(candle.close),
        str(candle.volume),
    ]


class CandleCSVStorage:
    """Persists completed candles to an append-only CSV file."""

    def __init__(self, path: Path) -> None:
        self._path = path
        self._lock = asyncio.Lock()
        self._persisted_keys: set[tuple[str, str]] = set()
        self._pending: list[Candle] = []
        self._pending_keys: set[tuple[str, str]] = set()
        self._started = False
        self.rows_written = 0
        self.duplicates_skipped = 0
        self.write_failures = 0

    @property
    def path(self) -> Path:
        """Location of the CSV file."""
        return self._path

    @property
    def pending_count(self) -> int:
        """Candles accepted but not yet on disk (non-zero only after a failed write)."""
        return len(self._pending)

    async def start(self) -> None:
        """Create the directory and load the keys of rows already in the file."""
        async with self._lock:
            if self._started:
                return
            try:
                keys = await asyncio.to_thread(self._load_existing_keys)
            except CSVSchemaError as exc:
                raise CSVStorageError(str(exc)) from exc
            self._persisted_keys = keys
            self._started = True
            logger.info("Candle storage ready at %s (%d existing rows)", self._path, len(keys))

    async def save(self, candles: Iterable[Candle]) -> int:
        """Queue ``candles`` (skipping duplicates) and try to write everything pending. Returns rows written now."""
        if not self._started:
            await self.start()
        async with self._lock:
            for candle in candles:
                key = candle.key
                if key in self._persisted_keys or key in self._pending_keys:
                    self.duplicates_skipped += 1
                    logger.debug("Skipping duplicate candle %s", key)
                    continue
                self._pending.append(candle)
                self._pending_keys.add(key)
            return await self._flush_pending()

    async def close(self) -> None:
        """Make a last attempt to write pending candles. Anything still unwritten is logged as an error."""
        async with self._lock:
            if self._pending:
                await self._flush_pending()
            if self._pending:
                logger.error("%d candle(s) could not be persisted to %s", len(self._pending), self._path)

    async def _flush_pending(self) -> int:
        if not self._pending:
            return 0
        batch = list(self._pending)
        rows = [candle_to_row(candle) for candle in batch]
        try:
            written = await asyncio.to_thread(append_rows, self._path, CANDLE_HEADER, rows)
        except CSVSchemaError as exc:
            self.write_failures += 1
            raise CSVStorageError(str(exc)) from exc
        except OSError as exc:
            self.write_failures += 1
            logger.error("Writing %d candle(s) to %s failed (%s); will retry", len(batch), self._path, exc)
            return 0
        for candle in batch:
            self._persisted_keys.add(candle.key)
        self._pending.clear()
        self._pending_keys.clear()
        self.rows_written += written
        return written

    def _load_existing_keys(self) -> set[tuple[str, str]]:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        rows = read_rows(self._path)
        if rows and tuple(rows[0].keys()) != CANDLE_HEADER:
            raise CSVSchemaError(f"{self._path} has an unexpected header: {list(rows[0].keys())}")
        return {(row["instrument"], row["timestamp"]) for row in rows}
