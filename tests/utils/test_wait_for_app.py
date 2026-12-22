from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, MagicMock, Mock

import aiohttp
import pytest
import urllib3
from spark_on_k8s.utils import app_manager, async_app_manager
from spark_on_k8s.utils.spark_app_status import SparkAppStartupTimeoutError, SparkAppStatus


@pytest.mark.parametrize("already_running", [False, True])
def test_sync_waiter_propagates_api_errors(monkeypatch, already_running):
    error = app_manager.ApiException(status=403, reason="Forbidden")
    statuses = [error, SparkAppStatus.Succeeded]
    if already_running:
        statuses.insert(0, SparkAppStatus.Running)
    manager = app_manager.SparkAppManager(k8s_client_manager=MagicMock())
    status = Mock(side_effect=statuses)
    monkeypatch.setattr(manager, "app_status", status)
    sleep = Mock()
    monkeypatch.setattr(app_manager.time, "sleep", sleep)

    with pytest.raises(app_manager.ApiException) as raised:
        manager.wait_for_app(namespace="spark", pod_name="test-driver")

    assert raised.value is error
    assert status.call_count == (2 if already_running else 1)
    assert sleep.call_count == (1 if already_running else 0)


@pytest.mark.parametrize("already_running", [False, True])
def test_async_waiter_propagates_api_errors(monkeypatch, already_running):
    error = async_app_manager.ApiException(status=403, reason="Forbidden")
    statuses = [error, SparkAppStatus.Succeeded]
    if already_running:
        statuses.insert(0, SparkAppStatus.Running)
    manager = async_app_manager.AsyncSparkAppManager(k8s_client_manager=MagicMock())
    status = AsyncMock(side_effect=statuses)
    monkeypatch.setattr(manager, "app_status", status)
    sleep = AsyncMock()
    monkeypatch.setattr(async_app_manager.asyncio, "sleep", sleep)

    with pytest.raises(async_app_manager.ApiException) as raised:
        asyncio.run(manager.wait_for_app(namespace="spark", pod_name="test-driver"))

    assert raised.value is error
    assert status.call_count == (2 if already_running else 1)
    assert sleep.call_count == (1 if already_running else 0)


@pytest.mark.parametrize("asynchronous", [False, True])
def test_waiting_by_application_id_names_the_application_not_a_missing_pod(capsys, asynchronous):
    module = async_app_manager if asynchronous else app_manager
    manager_type = module.AsyncSparkAppManager if asynchronous else module.SparkAppManager
    manager = manager_type(k8s_client_manager=MagicMock())
    statuses = [SparkAppStatus.Running, SparkAppStatus.Succeeded]
    manager.app_status = AsyncMock(side_effect=statuses) if asynchronous else Mock(side_effect=statuses)
    call = manager.wait_for_app(namespace="spark", app_id="daily-job", poll_interval=0, should_print=True)
    observed = asyncio.run(call) if asynchronous else call
    assert observed is SparkAppStatus.Succeeded
    output = capsys.readouterr().out
    assert output == (
        "App daily-job status is Running, sleep 0s\nApp daily-job finished with status Succeeded\n"
    )


def test_sync_waiter_reports_a_deleted_pod_as_an_unknown_outcome(monkeypatch):
    from spark_on_k8s.utils.spark_app_status import SparkAppDeletedError

    manager = app_manager.SparkAppManager(k8s_client_manager=MagicMock())
    status = Mock(side_effect=app_manager.ApiException(status=404))
    monkeypatch.setattr(manager, "app_status", status)

    with pytest.raises(SparkAppDeletedError, match="Pod test-driver was deleted"):
        manager.wait_for_app(namespace="spark", pod_name="test-driver")

    status.assert_called_once()


def test_async_waiter_reports_a_deleted_pod_as_an_unknown_outcome(monkeypatch):
    from spark_on_k8s.utils.spark_app_status import SparkAppDeletedError

    manager = async_app_manager.AsyncSparkAppManager(k8s_client_manager=MagicMock())
    status = AsyncMock(side_effect=async_app_manager.ApiException(status=404))
    monkeypatch.setattr(manager, "app_status", status)

    with pytest.raises(SparkAppDeletedError, match="Pod test-driver was deleted"):
        asyncio.run(manager.wait_for_app(namespace="spark", pod_name="test-driver"))

    status.assert_awaited_once()


def _transient_errors(asynchronous):
    module = async_app_manager if asynchronous else app_manager
    transport = (
        aiohttp.ClientConnectionError("Connection lost")
        if asynchronous
        else urllib3.exceptions.ProtocolError("Connection aborted.")
    )
    return [
        module.ApiException(status=429, reason="Too Many Requests"),
        module.ApiException(status=500, reason="Internal Server Error"),
        module.ApiException(status=503, reason="Service Unavailable"),
        transport,
    ]


def _wait(asynchronous, monkeypatch, statuses):
    module = async_app_manager if asynchronous else app_manager
    manager_type = module.AsyncSparkAppManager if asynchronous else module.SparkAppManager
    manager = manager_type(k8s_client_manager=MagicMock())
    status = (AsyncMock if asynchronous else Mock)(side_effect=statuses)
    monkeypatch.setattr(manager, "app_status", status)
    if asynchronous:
        monkeypatch.setattr(module.asyncio, "sleep", AsyncMock())
        result = asyncio.run(manager.wait_for_app(namespace="spark", pod_name="test-driver"))
    else:
        monkeypatch.setattr(module.time, "sleep", Mock())
        result = manager.wait_for_app(namespace="spark", pod_name="test-driver")
    return result, status


@pytest.mark.parametrize("asynchronous", [False, True])
def test_waiters_keep_polling_through_transient_status_read_failures(monkeypatch, asynchronous):
    # One throttled or failed read must not end the wait: in Airflow, the cleanup that follows
    # an observation error can delete an application that is still running.
    errors = _transient_errors(asynchronous)
    statuses = [SparkAppStatus.Running, *errors, SparkAppStatus.Running, *errors, SparkAppStatus.Succeeded]

    result, status = _wait(asynchronous, monkeypatch, statuses)

    assert status.call_count == len(statuses)
    if asynchronous:
        assert result == SparkAppStatus.Succeeded


@pytest.mark.parametrize("asynchronous", [False, True])
def test_waiters_report_a_transient_failure_that_persists(monkeypatch, asynchronous):
    module = async_app_manager if asynchronous else app_manager
    errors = [module.ApiException(status=503, reason="Service Unavailable") for _ in range(5)]

    with pytest.raises(module.ApiException) as raised:
        _wait(asynchronous, monkeypatch, [SparkAppStatus.Running, *errors, SparkAppStatus.Succeeded])

    assert raised.value is errors[-1]


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("code", [400, 401, 403, 410])
def test_waiters_report_definitive_api_errors_at_once(monkeypatch, asynchronous, code):
    module = async_app_manager if asynchronous else app_manager
    error = module.ApiException(status=code, reason="Refused")

    with pytest.raises(module.ApiException) as raised:
        _wait(asynchronous, monkeypatch, [SparkAppStatus.Running, error, SparkAppStatus.Succeeded])

    assert raised.value is error


def test_async_waiter_retries_a_total_request_timeout(monkeypatch):
    # aiohttp's total request timer raises TimeoutError directly, outside ClientError.
    statuses = [
        TimeoutError("request timed out"),
        SparkAppStatus.Running,
        *_transient_errors(True),
        SparkAppStatus.Succeeded,
    ]

    result, status = _wait(True, monkeypatch, statuses)

    assert result == SparkAppStatus.Succeeded
    assert status.await_count == len(statuses)


def test_async_waiter_reports_the_last_consecutive_request_timeout(monkeypatch):
    errors = [TimeoutError("request timed out") for _ in range(5)]

    with pytest.raises(TimeoutError) as raised:
        _wait(True, monkeypatch, [*errors, SparkAppStatus.Succeeded])

    assert raised.value is errors[-1]


def test_async_waiter_keeps_the_pending_startup_deadline_after_a_request_timeout():
    manager = async_app_manager.AsyncSparkAppManager(k8s_client_manager=MagicMock())
    manager.app_status = AsyncMock(
        side_effect=[TimeoutError(), SparkAppStatus.Pending, SparkAppStatus.Succeeded]
    )

    with pytest.raises(SparkAppStartupTimeoutError):
        asyncio.run(
            manager.wait_for_app(
                namespace="spark", pod_name="test-driver", startup_deadline=0, poll_interval=0
            )
        )

    assert manager.app_status.await_count == 2


def test_async_waiter_propagates_cancellation_during_a_timeout_retry(monkeypatch):
    cancelled = asyncio.CancelledError()

    with pytest.raises(asyncio.CancelledError) as raised:
        _wait(True, monkeypatch, [TimeoutError(), cancelled, SparkAppStatus.Succeeded])

    assert raised.value is cancelled
    async_app_manager.asyncio.sleep.assert_awaited_once_with(10)
