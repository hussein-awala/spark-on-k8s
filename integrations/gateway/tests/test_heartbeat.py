"""Transient control-plane failures may not extend or prematurely cancel a live Spark call."""

from __future__ import annotations

import time
from dataclasses import replace
from threading import Event
from unittest.mock import Mock

import pytest
from spark_on_k8s_gateway.contracts import GatewayError
from spark_on_k8s_gateway.proxy import _Proxy
from test_proxy import AUTH, POLICY, USER, plan, relay as relay


def test_temporary_registry_failure_does_not_cancel_or_replay_sql(relay):
    recovered = Event()
    relay.backend.failure = "wait"
    relay.store.begin.side_effect = lambda *_: time.monotonic() + 1.5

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
    assert relay.store.finish.call_args.kwargs["success"] is True
    relay.store.poison.assert_not_called()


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
