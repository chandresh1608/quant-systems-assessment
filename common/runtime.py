"""Process-lifecycle helpers that work the same way on Windows and Linux."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import signal

logger = logging.getLogger(__name__)


def install_stop_signal_handlers(stop_event: asyncio.Event) -> None:
    """Set ``stop_event`` when the process receives SIGINT or SIGTERM.

    On POSIX, signal handlers are registered on the running loop. On Windows,
    ``loop.add_signal_handler`` is not available; there, Ctrl+C is handled by
    ``asyncio.run``, which cancels the main task. Entry points therefore treat
    ``CancelledError`` in the main coroutine as a request to stop as well.
    """
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError, RuntimeError, ValueError):
            loop.add_signal_handler(sig, stop_event.set)


async def wait_for_stop(stop_event: asyncio.Event, duration_s: float | None) -> None:
    """Return when ``stop_event`` is set, after ``duration_s`` seconds, or on Ctrl+C on Windows."""
    try:
        if duration_s is None:
            await stop_event.wait()
        else:
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop_event.wait(), timeout=duration_s)
    except asyncio.CancelledError:
        # Windows Ctrl+C: asyncio.run cancelled the main task. Undo that one
        # cancellation so the caller's graceful shutdown can still await work.
        task = asyncio.current_task()
        if task is not None:
            task.uncancel()
        logger.info("Interrupt received")
