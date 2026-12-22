from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock

import pytest
from kubernetes_asyncio.client import ApiException
from spark_on_k8s.k8s.async_client import KubernetesAsyncClientManager


@pytest.mark.parametrize("cancelled", [False, True])
def test_async_cleanup_preserves_the_request_failure_or_cancellation(monkeypatch, cancelled):
    manager = KubernetesAsyncClientManager()
    client = AsyncMock()
    client.close.side_effect = OSError("private connection detail")
    monkeypatch.setattr(manager, "create_client", AsyncMock(return_value=client))
    failure = asyncio.CancelledError() if cancelled else ApiException(status=403)

    async def request():
        async with manager.client():
            raise failure

    with pytest.raises(type(failure)) as raised:
        asyncio.run(request())

    assert raised.value is failure
    client.close.assert_awaited_once()
    assert any("OSError" in note for note in failure.__notes__)
    assert all("private connection detail" not in note for note in failure.__notes__)


def test_async_close_error_surfaces_after_a_successful_request(monkeypatch):
    manager = KubernetesAsyncClientManager()
    client = AsyncMock()
    error = OSError("close failed")
    client.close.side_effect = error
    monkeypatch.setattr(manager, "create_client", AsyncMock(return_value=client))

    async def request():
        async with manager.client():
            pass

    with pytest.raises(OSError) as raised:
        asyncio.run(request())

    assert raised.value is error
    client.close.assert_awaited_once()


@pytest.mark.parametrize("request_fails", [False, True])
@pytest.mark.parametrize("close_fails", [False, True])
def test_cancellation_during_close_preserves_the_first_failure(monkeypatch, request_fails, close_fails):
    async def scenario():
        closing = asyncio.Event()
        release = asyncio.Event()
        closed = asyncio.Event()

        async def close():
            closing.set()
            await release.wait()
            closed.set()
            if close_fails:
                raise OSError("private connection detail")

        manager = KubernetesAsyncClientManager()
        client = AsyncMock()
        client.close.side_effect = close
        monkeypatch.setattr(manager, "create_client", AsyncMock(return_value=client))
        failure = ApiException(status=403) if request_fails else None

        async def request():
            async with manager.client():
                if failure is not None:
                    raise failure

        task = asyncio.create_task(request())
        try:
            await asyncio.wait_for(closing.wait(), timeout=2)
            task.cancel("disconnect")
            await asyncio.sleep(0)
            task.cancel("shutdown")
            await asyncio.sleep(0)
            assert not task.done()
            release.set()
            with pytest.raises(ApiException if request_fails else asyncio.CancelledError) as raised:
                await asyncio.wait_for(task, timeout=2)
            assert closed.is_set()
            if request_fails:
                assert raised.value is failure
            else:
                assert raised.value.args == ("disconnect",)
            if close_fails:
                assert any("OSError" in note for note in raised.value.__notes__)
                assert all("private connection detail" not in note for note in raised.value.__notes__)
            client.close.assert_awaited_once()
            assert asyncio.all_tasks() == {asyncio.current_task()}
        finally:
            release.set()
            await asyncio.gather(task, return_exceptions=True)

    asyncio.run(scenario())
