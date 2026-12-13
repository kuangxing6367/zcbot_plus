"""SDK 最小验收用例：真跑、不 skip。"""

import pytest

from zcbot_plus.sdk import (
    Context,
    Event,
    PluginManifest,
    Receipt,
    RedispatchGuard,
    RedispatchKey,
)


def test_receipt_coercion():
    assert Receipt.coerce(None) is Receipt.CONTINUE
    assert Receipt.coerce(True) is Receipt.CONTINUE
    assert Receipt.coerce(False) is Receipt.SHORT_CIRCUIT
    assert Receipt.coerce("continue") is Receipt.CONTINUE
    assert Receipt.coerce("short_circuit") is Receipt.SHORT_CIRCUIT
    assert Receipt.coerce("redispatch") is Receipt.REDISPATCH
    assert Receipt.coerce(Receipt.REDISPATCH) is Receipt.REDISPATCH
    assert [item.value for item in Receipt] == ["continue", "short_circuit", "redispatch"]


@pytest.mark.parametrize("bad", ["bogus", "", 1, [], object()])
def test_receipt_rejects_unknown(bad):
    with pytest.raises((ValueError, TypeError)):
        Receipt.coerce(bad)


def test_event_identity():
    event = Event(event_id="e-1", round=2, kind="message", payload={"text": "hi"})
    assert (event.event_id, event.round, event.kind) == ("e-1", 2, "message")
    assert event.payload == {"text": "hi"}


@pytest.mark.parametrize(
    "kwargs",
    [
        {"event_id": "", "round": 0, "kind": "m"},
        {"event_id": 1, "round": 0, "kind": "m"},
        {"event_id": "e", "round": -1, "kind": "m"},
        {"event_id": "e", "round": True, "kind": "m"},
        {"event_id": "e", "round": 0, "kind": ""},
    ],
)
def test_event_rejects_bad_fields(kwargs):
    with pytest.raises(ValueError):
        Event(**kwargs)


def test_redispatch_guard_dedup_and_round_limit():
    guard = RedispatchGuard(max_round=3)
    event = Event(event_id="e-1", round=1, kind="m")

    assert guard.allow(event, "plugin.a") is True
    assert guard.is_replay(event, "plugin.a") is True
    assert guard.allow(event, "plugin.a") is False
    assert guard.allow(event, "plugin.b") is True

    assert guard.exceeds_round(Event(event_id="e-1", round=3, kind="m")) is True
    assert guard.allow(Event(event_id="e-1", round=3, kind="m"), "plugin.c") is False
    assert guard.key_of(event, "plugin.a") == RedispatchKey("e-1", 1, "plugin.a")


def test_redispatch_guard_rejects_bad_max_round():
    with pytest.raises(ValueError):
        RedispatchGuard(max_round=0)
    with pytest.raises(ValueError):
        RedispatchGuard(max_round=True)


def test_manifest_valid_and_dict():
    manifest = PluginManifest(
        name="echo",
        api_version="v1",
        hooks=("message", "notice"),
        commands=("ping",),
        write_intents=("db.kv",),
        untrusted=True,
    )
    data = manifest.to_dict()
    assert data["hooks"] == ["message", "notice"]
    assert data["commands"] == ["ping"]
    assert data["untrusted"] is True
    assert data["isolation_group"] == "default"


@pytest.mark.parametrize(
    "kwargs",
    [
        {"name": "", "api_version": "v1"},
        {"name": "x", "api_version": ""},
        {"name": "x", "api_version": "v1", "hooks": ("a", "a")},
        {"name": "x", "api_version": "v1", "commands": ("a", "a")},
        {"name": "x", "api_version": "v1", "write_intents": ("a", "a")},
        {"name": "x", "api_version": "v1", "hooks": ["a"]},
        {"name": "x", "api_version": "v1", "hooks": ("",)},
    ],
)
def test_manifest_rejects_bad_fields(kwargs):
    with pytest.raises(ValueError):
        PluginManifest(**kwargs)


def test_context_registration_and_log():
    manifest = PluginManifest(name="echo", api_version="v1", hooks=("message",))
    records = []
    ctx = Context(manifest, log_sink=records.append)

    @ctx.on("message")
    def on_message(event):
        return Receipt.CONTINUE

    @ctx.command("ping")
    def ping():
        return "pong"

    assert ctx.handlers_of("message") == (on_message,)
    assert ctx.handlers_of("unknown") == ()
    assert ctx.has_command("ping") is True
    assert ctx.has_command("missing") is False
    assert ctx.manifest is manifest

    ctx.log("INFO", "hello", plugin="echo")
    ctx.log("ERROR", "boom")
    assert [item["level"] for item in records] == ["INFO", "ERROR"]
    assert records[0]["plugin"] == "echo"


def test_context_rejects_bad_log_level():
    ctx = Context(PluginManifest(name="x", api_version="v1"))
    with pytest.raises(ValueError):
        ctx.log("TRACE", "no such level")


def test_context_duplicate_command_rejected():
    ctx = Context(PluginManifest(name="x", api_version="v1"))

    @ctx.command("only")
    def first():
        return 1

    with pytest.raises(ValueError):

        @ctx.command("only")
        def second():
            return 2


def test_context_redispatch_request():
    event = Event(event_id="e-1", round=0, kind="message")
    assert Context.redispatch(event) is Receipt.REDISPATCH
