from __future__ import annotations

from threading import Event
from unittest.mock import Mock

import pytest
from dbt.adapters.spark_on_k8s import query_timeout
from dbt_common.exceptions import DbtRuntimeError


def test_no_timer_by_default(monkeypatch):
    timer = Mock()
    monkeypatch.setattr(query_timeout, "Timer", timer)
    with query_timeout.statement_timer(None, Mock()):
        pass
    timer.assert_not_called()


@pytest.mark.parametrize("fails", [True, False])
def test_disarm_before_the_connection_can_be_reused(monkeypatch, fails):
    timer = Mock()
    monkeypatch.setattr(query_timeout, "Timer", timer)
    cancel = Mock()

    def statement():
        with query_timeout.statement_timer(30, cancel):
            if fails:
                raise ValueError("SQL failed")

    if fails:
        with pytest.raises(ValueError, match="SQL failed"):
            statement()
    else:
        statement()
    timer.return_value.cancel.assert_called_once_with()
    timer.return_value.join.assert_called_once_with()
    cancel.assert_not_called()


@pytest.mark.parametrize("interrupt_fails", [False, True])
def test_expiry_takes_precedence_over_late_success_or_driver_error(interrupt_fails):
    event = Event()

    def cancel():
        event.set()
        if interrupt_fails:
            raise OSError("private transport details")

    with pytest.raises(DbtRuntimeError, match="Query exceeded timeout") as exc:
        with query_timeout.statement_timer(0.01, cancel):
            event.wait(5)
            if interrupt_fails:
                raise RuntimeError("driver interrupted")

    assert event.is_set()
    assert ("interruption request failed" in str(exc.value)) is interrupt_fails
    assert "Check for completed writes" in str(exc.value)
    assert "private transport details" not in str(exc.value)


def test_late_statement_loses_even_if_timer_thread_was_delayed(monkeypatch):
    monkeypatch.setattr(query_timeout, "monotonic", Mock(side_effect=[10, 12]))
    monkeypatch.setattr(query_timeout, "Timer", Mock())
    cancel = Mock()
    with pytest.raises(DbtRuntimeError, match="Query exceeded timeout"):
        with query_timeout.statement_timer(1, cancel):
            pass
    cancel.assert_called_once_with()


def test_timeout_never_replaces_a_keyboard_interrupt(monkeypatch):
    timer = Mock()
    monkeypatch.setattr(query_timeout, "Timer", timer)
    cancel = Mock()
    with pytest.raises(KeyboardInterrupt):
        with query_timeout.statement_timer(30, cancel):
            timer.call_args.args[1]()
            raise KeyboardInterrupt
    timer.return_value.join.assert_called_once_with()
    cancel.assert_called_once_with()
