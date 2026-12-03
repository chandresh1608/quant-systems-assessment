"""Blocking CSV helpers that are safe to append to.

Every function here does blocking file I/O. Async callers must run them in a
worker thread (``asyncio.to_thread``) so the event loop is never stalled.
"""

from __future__ import annotations

import csv
import io
import logging
import os
from collections.abc import Iterable, Sequence
from pathlib import Path

logger = logging.getLogger(__name__)


class CSVSchemaError(ValueError):
    """Raised when an existing CSV file's header does not match the expected schema."""


def _read_header(path: Path) -> list[str] | None:
    """Return the header row of ``path``, or ``None`` if the file is missing or empty."""
    if not path.exists() or path.stat().st_size == 0:
        return None
    with path.open("r", newline="", encoding="utf-8") as handle:
        reader = csv.reader(handle)
        return next(reader, None)


def _ends_with_newline(path: Path) -> bool:
    with path.open("rb") as handle:
        handle.seek(-1, os.SEEK_END)
        return handle.read(1) in (b"\n", b"\r")


def append_rows(path: Path, header: Sequence[str], rows: Iterable[Sequence[object]]) -> int:
    """Append ``rows`` to ``path`` and write ``header`` only if the file is new or empty.

    How the write is kept safe:

    * Parent directories are created automatically.
    * The whole batch is rendered in memory and written with one ``write`` call,
      then flushed and ``fsync``-ed, so a batch is never interleaved with another
      writer in this process and is on disk when the call returns.
    * If a previous crash left a partial last line, a newline is written first
      so new rows are never glued onto that fragment.
    * The header of an existing file is checked so data is never appended to a
      file with a different schema.

    Returns the number of data rows written.
    """
    rows = list(rows)
    if not rows:
        return 0
    path.parent.mkdir(parents=True, exist_ok=True)

    existing_header = _read_header(path)
    if existing_header is not None and existing_header != list(header):
        raise CSVSchemaError(
            f"{path} has header {existing_header!r}; expected {list(header)!r}"
        )

    buffer = io.StringIO()
    if existing_header is not None and not _ends_with_newline(path):
        logger.warning("%s did not end with a newline (torn write?); repairing", path)
        buffer.write("\n")
    writer = csv.writer(buffer, lineterminator="\n")
    if existing_header is None:
        writer.writerow(header)
    writer.writerows(rows)

    with path.open("a", newline="", encoding="utf-8") as handle:
        handle.write(buffer.getvalue())
        handle.flush()
        os.fsync(handle.fileno())
    return len(rows)


def read_rows(path: Path) -> list[dict[str, str]]:
    """Read every row of ``path`` as a dict. Returns an empty list if the file does not exist."""
    if not path.exists():
        return []
    with path.open("r", newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))
