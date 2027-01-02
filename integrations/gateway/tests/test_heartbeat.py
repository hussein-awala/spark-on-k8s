"""Transient control-plane failures may not extend or prematurely cancel a live Spark call."""

from __future__ import annotations

import time
from dataclasses import replace
from threading import Event
from unittest.mock import Mock

import pytest
from spark_on_k8s_gateway import proxy
from spark_on_k8s_gateway.contracts import GatewayError
from spark_on_k8s_gateway.proxy import _Proxy
from test_proxy import AUTH, POLICY, USER, plan, relay as relay


def test_temporary_registry_failure_does_not_cancel_or_replay_sql(relay):
    recovered = Event()
    relay.backend.failure = "wait"
    relay.store.begin.side_effect = lambda *_, **__: time.monotonic() + 1.5
    relay.store.finish.side_effect = [GatewayError("unavailable", "Failover"), None]

    def heartbeat(_):
        if relay.store.touch.call_count == 1:
            raise GatewayError("unavailable", "Failover")
        recovered.set()
        return time.monotonic() + 2

    relay.store.touch.side_effect = heartbeat
    stream = relay.stub.ExecutePlan(plan(relay), metadata=AUTH, timeout=5)
    assert next(stream).arrow_batch.data == b"first"
    assert recovered.wait(2)
    relay.backend.resume.set()
    assert [r.arrow_batch.data for r in stream] == [b"second"]
    relay.store.begin.assert_called_once()
    assert relay.store.finish.call_count == 2
    assert relay.store.finish.call_args.kwargs["deadline"] > time.monotonic() + 1
    assert relay.store.finish.call_args.kwargs["success"] is True
    relay.store.poison.assert_not_called()


@pytest.mark.parametrize("finishing", [False, True])
@pytest.mark.parametrize("lease,client", [(1.0, 10.0), (10.0, 0.5), (10.0, 10.0)])
def test_write_retries_stop_at_the_earliest_deadline(monkeypatch, finishing, lease, client):
    clock = Mock()
    clock.monotonic.return_value = 10.0

    def advance(delay):
        clock.monotonic.return_value += delay

    clock.sleep.side_effect = advance
    monkeypatch.setattr(proxy, "time", clock)
    context = Mock()
    context.time_remaining.return_value = client
    context.is_active.return_value = True
    write = Mock(side_effect=GatewayError("unavailable", "Registry unavailable."))
    with pytest.raises(GatewayError) as error:
        proxy._registry_write(context, 10 + lease, write, finishing=finishing)
    assert error.value.code == "unavailable"
    assert ("Verify write outcomes" in str(error.value)) is finishing
    deadline = 10 + min(lease, client, 3.0)
    assert write.call_count > 1
    assert all(call.args == (deadline,) for call in write.call_args_list)
    assert deadline - 0.4 <= clock.monotonic() < deadline


@pytest.mark.parametrize("reason", ["lost", "conflict", "unauthenticated", "forbidden"])
def test_permanent_registry_failure_is_never_retried(reason):
    context = Mock()
    context.time_remaining.return_value = None
    write = Mock(side_effect=GatewayError(reason, "Denied"))
    with pytest.raises(GatewayError, match="Denied"):
        proxy._registry_write(context, time.monotonic() + 10, write)
    write.assert_called_once()


def test_disconnect_stops_retries_but_permits_one_cleanup_attempt():
    context = Mock()
    context.is_active.return_value = False
    context.time_remaining.return_value = 0
    write = Mock(side_effect=GatewayError("unavailable", "Outage"))
    with pytest.raises(GatewayError, match="disconnected"):
        proxy._registry_write(context, time.monotonic() + 10, write)
    write.assert_not_called()
    with pytest.raises(GatewayError, match="Verify write outcomes"):
        proxy._registry_write(context, time.monotonic() + 10, write, finishing=True)
    write.assert_called_once()


def test_temporary_identity_reload_and_later_explicit_renewal():
    renewed = Event()
    channel = Mock()
    store = Mock()
    auth = Mock(side_effect=[GatewayError("unavailable", "Reloading"), USER, USER, USER, USER, USER, USER])

    def touch(_):
        renewed.set()
        return time.monotonic() + 2

    store.touch.side_effect = touch
    proxy = _Proxy(store, {}, auth, 1)
    start = time.monotonic()
    with proxy._watch(channel, None, "credential", USER, POLICY, start + 0.6):
        assert renewed.wait(1)
        time.sleep(0.4)
        assert time.monotonic() > start + 0.6
    channel.close.assert_not_called()


@pytest.mark.parametrize(
    "reason", ["unavailable", "unreadable", "revoked", "changed", "blocked", "expired_token"]
)
def test_failed_checks_are_bounded_by_last_confirmed_expiry(reason):
    closed = Event()
    unblock = Event()
    user = USER
    start = time.monotonic()
    deadline = start + 0.65
    if reason == "expired_token":
        user = replace(USER, valid_until=deadline)
        deadline += 3
    channel = Mock()
    channel.close.side_effect = closed.set
    store = Mock()
    auth = Mock(return_value=user)
    if reason in ("unavailable", "expired_token"):
        store.touch.side_effect = GatewayError("unavailable", "Outage")
    elif reason == "unreadable":
        auth.side_effect = GatewayError("unavailable", "Outage")
    elif reason == "blocked":
        store.touch.side_effect = lambda *_: unblock.wait(5) and time.monotonic() + 5
    elif reason == "changed":
        auth.return_value = replace(user, profile="untrusted")
    else:
        auth.side_effect = GatewayError("unauthenticated", "Revoked")
    proxy = _Proxy(store, {}, auth, 1)
    try:
        with (
            pytest.raises(GatewayError, match="ownership lost"),
            proxy._watch(channel, None, "credential", user, POLICY, deadline),
        ):
            assert closed.wait(1.5)
            elapsed = time.monotonic() - start
        if reason in ("revoked", "changed"):
            assert elapsed < 0.6
            store.touch.assert_not_called()
        else:
            assert 0.64 <= elapsed < 1.5
            if reason == "unreadable":
                assert auth.call_count > 1
                store.touch.assert_not_called()
            elif reason == "unavailable":
                assert store.touch.call_count > 1
    finally:
        unblock.set()


def test_expired_before_dispatch_is_not_authorized():
    with (
        pytest.raises(GatewayError, match="expired before dispatch"),
        _Proxy(Mock(), {}, Mock(), 1)._watch(
            Mock(), None, "credential", USER, POLICY, time.monotonic() - 0.1
        ),
    ):
        pytest.fail("Dispatched beyond the confirmed lease")
