"""Cooperative statement deadlines for managed Spark SQL connections."""

from __future__ import annotations

from contextlib import contextmanager
from threading import Timer
from time import monotonic
from typing import TYPE_CHECKING

from dbt_common.exceptions import DbtRuntimeError

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator


@contextmanager
def statement_timer(seconds: int | None, cancel: Callable[[], None]) -> Iterator[float | None]:
    """Yield the monotonic deadline. Request interruption on expiry and join the callback."""
    if seconds is None:
        yield
        return

    expired = False
    interrupt_failed = False

    def interrupt() -> None:
        nonlocal expired, interrupt_failed
        expired = True
        try:
            cancel()
        except Exception:
            interrupt_failed = True

    deadline = monotonic() + seconds
    timer = Timer(seconds, interrupt)
    timer.daemon = True
    timer.start()
    try:
        try:
            yield deadline
        finally:
            overdue = monotonic() >= deadline
            # cancel() alone can race a callback that already started.
            timer.cancel()
            timer.join()
            # A busy worker can finish after the deadline before the timer
            # thread runs. Invalidate this connection in that case too.
            if overdue and not expired:
                interrupt()
    except Exception:
        if not expired:
            raise

    if expired:
        message = f"Query exceeded timeout of {seconds} seconds."
        if interrupt_failed:
            message += " The interruption request failed."
        raise DbtRuntimeError(message + " Check for completed writes before retrying.")
