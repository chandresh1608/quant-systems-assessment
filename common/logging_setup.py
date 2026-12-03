"""Logging configuration shared by the command-line entry points."""

from __future__ import annotations

import logging
import logging.handlers
from pathlib import Path

LOG_FORMAT = "%(asctime)s.%(msecs)03d | %(levelname)-7s | %(name)-34s | %(message)s"
DATE_FORMAT = "%Y-%m-%d %H:%M:%S"


def configure_logging(app_name: str, log_dir: Path, level: str | int = "INFO") -> Path:
    """Send logs to the console and to a rotating file at ``log_dir/<app_name>.log``.

    Calling this again replaces the handlers from the previous call, so it is
    safe to call more than once (for example from tests).
    Returns the path of the log file.
    """
    log_dir.mkdir(parents=True, exist_ok=True)
    log_file = log_dir / f"{app_name}.log"
    formatter = logging.Formatter(LOG_FORMAT, datefmt=DATE_FORMAT)

    console = logging.StreamHandler()
    console.setFormatter(formatter)
    file_handler = logging.handlers.RotatingFileHandler(
        log_file, maxBytes=5 * 1024 * 1024, backupCount=3, encoding="utf-8"
    )
    file_handler.setFormatter(formatter)

    root = logging.getLogger()
    for handler in list(root.handlers):
        root.removeHandler(handler)
        handler.close()
    root.addHandler(console)
    root.addHandler(file_handler)
    root.setLevel(level)
    # The websockets library logs every handshake at INFO; keep it quieter.
    logging.getLogger("websockets").setLevel(logging.WARNING)
    return log_file
