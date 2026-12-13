"""事件分发器验收：串行回执、短路、重分发终止、UDP 注入幂等。"""

import pytest

from zcbot_plus.core.dispatcher import EventDispatcher, event_from_envelope
from zcbot_plus.ipc.datagram import DatagramChannel, ReceiptRecord
from zcbot_plus.ipc.envelope import Envelope
from zcbot_plus.sdk.context import Context
from zcbot_plus.sdk.event import Event, RedispatchGuard
from zcbot_plus.sdk.manifest import PluginManifest
from zcbot_plus.sdk.receipt import Receipt


def make_event(payload=None):
    return Event(event_id="e-1", round=0, kind="message", payload=payload)


def test_continue_chain_runs_in_registration_order():
    dispatcher = EventDispatcher()
    calls = []

    for name in ("a", "b", "c"):

        def handler(event, name=name):
            calls.append((name, event.round))
            return Receipt.CONTINUE

        dispatcher.register("message", f"plugin.{name}", handler)

    outcome = dispatcher.dispatch(make_event({"text": "hi"}))

    assert calls == [("a", 0), ("b", 0), ("c", 0)]
    assert outcome.events == (make_event({"text": "hi"}),)
    assert outcome.redispatched is False


def test_short_circuit_stops_later_handlers():
    dispatcher = EventDispatcher()
    calls = []

    def first(event):
        calls.append("first")
        return Receipt.CONTINUE

    def stop(event):
        calls.append("stop")
        return False

    def never(event):
        calls.append("never")
        return Receipt.CONTINUE

    dispatcher.register("message", "plugin.first", first)
    dispatcher.register("message", "plugin.stop", stop)
    dispatcher.register("message", "plugin.never", never)

    outcome = dispatcher.dispatch(make_event())

    assert calls == ["first", "stop"]
    assert [item.round for item in outcome.events] == [0]


def test_handler_exception_is_fail_closed_and_logged():
    records = []
    dispatcher = EventDispatcher(log_sink=records.append)
    calls = []

    def boom(event):
        calls.append("boom")
        raise RuntimeError("guard exploded")

    def never(event):
        calls.append("never")
        return Receipt.CONTINUE

    dispatcher.register("message", "plugin.guard", boom)
    dispatcher.register("message", "plugin.never", never)

    outcome = dispatcher.dispatch(make_event())

    assert calls == ["boom"]
    assert [item.round for item in outcome.events] == [0]
    assert len(records) == 1
    assert records[0]["level"] == "ERROR"
    assert records[0]["plugin_id"] == "plugin.guard"
    assert records[0]["kind"] == "message"
    assert "RuntimeError" in records[0]["message"]


def test_redispatch_runs_next_round_with_changed_payload():
    dispatcher = EventDispatcher()
    seen = []

    def handler(event):
        seen.append((event.round, event.payload["attempt"]))
        if event.round == 0:
            event.payload["attempt"] = 1
            return Receipt.REDISPATCH
        return Receipt.CONTINUE

    dispatcher.register("message", "plugin.retry", handler)

    outcome = dispatcher.dispatch(make_event({"attempt": 0}))

    assert seen == [(0, 0), (1, 1)]
    assert [item.round for item in outcome.events] == [0, 1]
    assert outcome.redispatched is True
    assert outcome.final_event.round == 1


def test_redispatch_stops_at_max_round():
    dispatcher = EventDispatcher(guard=RedispatchGuard(max_round=1))
    rounds = []

    def handler(event):
        rounds.append(event.round)
        event.payload["tries"] = event.payload.get("tries", 0) + 1
        return Receipt.REDISPATCH

    dispatcher.register("message", "plugin.retry", handler)

    outcome = dispatcher.dispatch(make_event({"tries": 0}))

    assert rounds == [0, 1]
    assert [item.round for item in outcome.events] == [0, 1]


def test_redispatch_stops_on_duplicate_key():
    guard = RedispatchGuard(max_round=3)
    event = make_event({"tries": 0})
    assert guard.allow(event, "plugin.retry") is True

    dispatcher = EventDispatcher(guard=guard)
    rounds = []

    def handler(current):
        rounds.append(current.round)
        current.payload["tries"] += 1
        return Receipt.REDISPATCH

    dispatcher.register("message", "plugin.retry", handler)

    outcome = dispatcher.dispatch(event)

    assert rounds == [0]
    assert [item.round for item in outcome.events] == [0]


def test_redispatch_stops_when_payload_is_unchanged():
    dispatcher = EventDispatcher()
    rounds = []

    def handler(event):
        rounds.append(event.round)
        return Receipt.REDISPATCH

    dispatcher.register("message", "plugin.retry", handler)

    outcome = dispatcher.dispatch(make_event({"text": "same"}))

    assert rounds == [0]
    assert [item.round for item in outcome.events] == [0]
    assert outcome.redispatched is False


def test_event_from_envelope_and_dispatch():
    envelope = Envelope(t="event", id="evt-9", method="message", params={"text": "hi"})
    event = event_from_envelope(envelope)

    assert (event.event_id, event.round, event.kind) == ("evt-9", 0, "message")
    assert event.payload == {"text": "hi"}

    dispatcher = EventDispatcher()
    calls = []

    def handler(current):
        calls.append(current.event_id)
        return Receipt.CONTINUE

    dispatcher.register("message", "plugin.echo", handler)
    outcome = dispatcher.dispatch(envelope)

    assert calls == ["evt-9"]
    assert outcome.events == (event,)

    with pytest.raises(ValueError):
        event_from_envelope(Envelope(t="req", method="message"))
    with pytest.raises(ValueError):
        event_from_envelope(Envelope(t="event"))


def test_register_context_wires_handlers():
    manifest = PluginManifest(name="plugin.ctx", api_version="v1", hooks=("message",))
    ctx = Context(manifest)
    calls = []

    @ctx.on("message")
    def handler(event):
        calls.append(event.kind)
        return Receipt.CONTINUE

    dispatcher = EventDispatcher()
    dispatcher.register_context(ctx, ["message"])

    dispatcher.dispatch(make_event({"text": "hi"}))

    assert calls == ["message"]
    assert dispatcher.handlers_of("message") == (("plugin.ctx", handler),)


def test_datagram_injection_does_not_rerun_handler_on_retransmit():
    sender = DatagramChannel.bind()
    receiver = DatagramChannel.bind()
    dispatcher = EventDispatcher()
    runs = []

    def handler(event):
        runs.append(event.payload["n"])
        return Receipt.CONTINUE

    dispatcher.register("message", "plugin.echo", handler)

    try:
        envelope = Envelope(t="event", id="evt-udp", method="message", params={"n": 7})
        seq = sender.send(envelope, "nonce-evt-udp", receiver.address)

        got = receiver.receive(timeout=0.5)
        assert got is not None
        received, nonce, _ = got
        assert nonce == "nonce-evt-udp"

        outcome = dispatcher.dispatch(received)
        assert [item.round for item in outcome.events] == [0]
        receiver.acknowledge(nonce, ReceiptRecord(result={"runs": len(runs)}))

        assert sender.receive(timeout=0.5) is None
        assert sender.pending_count() == 0

        duplicate = Envelope.from_dict({**received.to_dict(), "seq": seq, "route_key": nonce})
        receiver.sock.sendto(duplicate.to_json().encode("utf-8"), receiver.address)

        assert receiver.receive(timeout=0.5) is None
        assert runs == [7]
        assert receiver.table.get(nonce) == ReceiptRecord(result={"runs": 1})
    finally:
        sender.sock.close()
        receiver.sock.close()
