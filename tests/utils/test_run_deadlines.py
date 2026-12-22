from __future__ import annotations

import threading
import time
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock

import pytest
from spark_on_k8s.utils import app_manager, run
from spark_on_k8s.utils.spark_app_status import SparkAppStatus


@pytest.mark.parametrize("phase", [SparkAppStatus.Running, SparkAppStatus.Pending])
@pytest.mark.parametrize("startup_timeout", [0, 5])
def test_overall_wait_deadline_caps_sleep(monkeypatch, phase, startup_timeout):
    clock = [100.0]
    monkeypatch.setattr(run.time, "monotonic", lambda: clock[0])
    slept = []

    def sleep(seconds):
        slept.append(seconds)
        clock[0] += seconds

    monkeypatch.setattr(run.time, "sleep", sleep)
    manager = app_manager.SparkAppManager(k8s_client_manager=MagicMock())
    status = Mock(return_value=phase)
    monkeypatch.setattr(manager, "app_status", status)
    with pytest.raises(TimeoutError, match="wait timeout"):
        manager.wait_for_app(
            namespace="spark", pod_name="driver", timeout=3, startup_timeout=startup_timeout, poll_interval=10
        )
    assert slept == [3]
    assert status.call_args.kwargs["request_timeout"] == 3


@pytest.mark.parametrize("status", [SparkAppStatus.Succeeded, SparkAppStatus.Failed, SparkAppStatus.Running])
def test_status_read_completing_at_the_deadline_only_times_out_when_not_terminal(monkeypatch, status):
    clock = [100.0]
    monkeypatch.setattr(run, "time", SimpleNamespace(monotonic=lambda: clock[0], sleep=Mock()))
    manager = app_manager.SparkAppManager(k8s_client_manager=MagicMock())

    def read(**kwargs):
        # The request started within the budget and its response arrives as the budget expires.
        clock[0] += kwargs["request_timeout"]
        return status

    monkeypatch.setattr(manager, "app_status", read)
    if status == SparkAppStatus.Running:
        with pytest.raises(TimeoutError, match="wait timeout"):
            manager.wait_for_app(namespace="spark", pod_name="driver", timeout=3)
    else:
        # A known final status is the outcome; the deadline only bounds further requests and sleeps.
        manager.wait_for_app(namespace="spark", pod_name="driver", timeout=3)


def test_quiet_log_watch_is_cancelled_and_closed_at_deadline(monkeypatch):
    real_monotonic = time.monotonic
    clock = [0.0]
    # Mock setup must not consume the budget for cancelling an active stream.
    monkeypatch.setattr(run, "time", SimpleNamespace(monotonic=lambda: clock[0], sleep=time.sleep))
    api = Mock()
    api.read_namespaced_pod.return_value = SimpleNamespace(
        status=SimpleNamespace(phase="Running"),
        spec=SimpleNamespace(containers=[SimpleNamespace(name="driver")]),
    )
    monkeypatch.setattr(app_manager.k8s, "CoreV1Api", Mock(return_value=api))
    stopped = threading.Event()
    closed = threading.Event()

    class QuietWatch:
        def stream(self, *args, **kwargs):
            clock[0] = 0.05
            assert 0 < kwargs["_request_timeout"] <= 0.05
            assert kwargs["container"] == "driver"
            try:
                assert stopped.wait(2), "The deadline failed to cancel a silent stream"
                return
                yield "unreachable"
            finally:
                closed.set()

        def stop(self):
            stopped.set()

    monkeypatch.setattr(app_manager.watch, "Watch", QuietWatch)
    manager = app_manager.SparkAppManager(k8s_client_manager=MagicMock())
    before = real_monotonic()
    with pytest.raises(TimeoutError, match="wait timeout"):
        manager.stream_logs(namespace="spark", pod_name="driver", timeout=0.05)
    assert real_monotonic() - before < 1.5
    assert stopped.is_set() and closed.is_set()


def test_log_stream_closes_generator_on_keyboard_interrupt(monkeypatch):
    api = Mock()
    api.read_namespaced_pod.return_value = SimpleNamespace(
        status=SimpleNamespace(phase="Running"),
        spec=SimpleNamespace(containers=[SimpleNamespace(name="driver")]),
    )
    monkeypatch.setattr(app_manager.k8s, "CoreV1Api", Mock(return_value=api))
    closed = []

    def stream(*args, **kwargs):
        try:
            yield "line"
            raise KeyboardInterrupt()
        finally:
            closed.append(True)

    watch = Mock()
    watch.stream.side_effect = stream
    monkeypatch.setattr(app_manager.watch, "Watch", Mock(return_value=watch))
    with pytest.raises(KeyboardInterrupt):
        app_manager.SparkAppManager(k8s_client_manager=MagicMock()).stream_logs(
            namespace="spark", pod_name="driver"
        )
    assert closed == [True]
    watch.stop.assert_called_once()


@pytest.mark.parametrize("method", ["wait_for_app", "stream_logs"])
@pytest.mark.parametrize("phase", ["Pending", "Running"])
def test_pending_poll_sleep_respects_startup_timeout_and_rechecks_at_deadline(monkeypatch, method, phase):
    from spark_on_k8s.utils.spark_app_status import SparkAppStartupTimeoutError

    clock = [100.0]
    sleeps = []

    def advance(seconds):
        sleeps.append(seconds)
        clock[0] += seconds

    monkeypatch.setattr(app_manager.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(run.time, "sleep", advance)
    api = Mock()
    api.read_namespaced_pod.side_effect = [
        SimpleNamespace(
            status=SimpleNamespace(phase=current),
            spec=SimpleNamespace(containers=[SimpleNamespace(name="driver")]),
        )
        for current in ("Pending", phase, "Succeeded")
    ]
    monkeypatch.setattr(app_manager.k8s, "CoreV1Api", Mock(return_value=api))
    watcher = Mock()
    watcher.stream.return_value = iter(())
    monkeypatch.setattr(app_manager.watch, "Watch", Mock(return_value=watcher))
    manager = app_manager.SparkAppManager(k8s_client_manager=MagicMock())
    wait = getattr(manager, method)
    options = {"namespace": "spark", "pod_name": "driver", "startup_timeout": 2}

    if phase == "Pending":
        with pytest.raises(SparkAppStartupTimeoutError, match="App startup timeout"):
            wait(**options)
        assert sleeps == [2]
        watcher.stream.assert_not_called()
        assert api.read_namespaced_pod.call_count == 2
    else:
        wait(**options)
        # Once Running, observation can continue beyond the startup deadline.
        assert sleeps == ([2, 10] if method == "wait_for_app" else [2])


def test_disabled_startup_timeout_keeps_the_pending_poll_interval(monkeypatch):
    sleeps = []
    monkeypatch.setattr(run.time, "sleep", sleeps.append)
    manager = app_manager.SparkAppManager(k8s_client_manager=MagicMock())
    manager.app_status = Mock(side_effect=[SparkAppStatus.Pending, SparkAppStatus.Succeeded])

    status = manager.wait_for_app(namespace="spark", pod_name="driver", startup_timeout=0, poll_interval=7)

    assert status == SparkAppStatus.Succeeded
    assert sleeps == [7]


def test_initial_unavailable_read_uses_startup_budget_before_overall_deadline(monkeypatch):
    from spark_on_k8s.utils.spark_app_status import SparkAppStartupTimeoutError

    sleeps = []
    monkeypatch.setattr(app_manager.time, "monotonic", lambda: 100 + sum(sleeps))
    monkeypatch.setattr(run.time, "sleep", sleeps.append)
    manager = app_manager.SparkAppManager(k8s_client_manager=MagicMock())
    manager.app_status = Mock(side_effect=[app_manager.ApiException(status=503), SparkAppStatus.Pending])

    with pytest.raises(SparkAppStartupTimeoutError):
        manager.wait_for_app(
            namespace="spark", pod_name="driver", startup_timeout=2, poll_interval=10, timeout=4
        )

    assert sleeps == [2]
    assert [call.kwargs["request_timeout"] for call in manager.app_status.call_args_list] == [4, 2]


@pytest.mark.parametrize(
    "first,timeout,expected_sleeps",
    [
        (SparkAppStatus.Pending, 5, [4, 1]),
        (SparkAppStatus.Pending, 4, [4, 4]),
        (SparkAppStatus.Running, 5, [4, 4]),
    ],
    ids=["pending", "uncertain-at-deadline", "already-running"],
)
def test_retry_sleeps_never_infer_a_startup_timeout(monkeypatch, first, timeout, expected_sleeps):
    sleeps = []
    monkeypatch.setattr(app_manager.time, "monotonic", lambda: 100 + sum(sleeps))
    monkeypatch.setattr(run.time, "sleep", sleeps.append)
    manager = app_manager.SparkAppManager(k8s_client_manager=MagicMock())
    manager.app_status = Mock(
        side_effect=[first, app_manager.ApiException(status=503), SparkAppStatus.Succeeded]
    )

    manager.wait_for_app(namespace="spark", pod_name="driver", startup_timeout=timeout, poll_interval=4)

    assert sleeps == expected_sleeps
    assert manager.app_status.call_count == 3
