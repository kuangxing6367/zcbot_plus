"""黑匣子验收：关键跃迁、单调序号、环形缓冲、独立 sink 与联合链路。"""

import pytest

from zcbot_plus.core.dispatcher import EventDispatcher
from zcbot_plus.provider import BlackBox, LogSampler, Transition
from zcbot_plus.sdk.event import Event, RedispatchGuard
from zcbot_plus.sdk.receipt import Receipt


class FakeClock:
    def __init__(self, now: float = 100.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


def _discard(record):
    """不需要观察写入时的空 sink。"""


def make_blackbox(sink=None, clock=None, max_entries=0):
    return BlackBox(
        sink if sink is not None else _discard,
        clock=clock or FakeClock(),
        max_entries=max_entries,
    )


def transitions_of(blackbox):
    return [record["transition"] for record in blackbox.records()]


def test_six_transitions_have_full_fields_and_monotonic_seq():
    clock = FakeClock(42.5)
    blackbox = make_blackbox(clock=clock)
    wanted = [
        Transition.ENTER,
        Transition.SHORT_CIRCUIT,
        Transition.REDISPATCH,
        Transition.CRASH,
        Transition.RESTART,
        Transition.CIRCUIT_BREAK,
    ]

    for index, transition in enumerate(wanted):
        blackbox.record(
            "message",
            f"e-{index}",
            index,
            f"plugin.{index}",
            transition,
            detail={"step": index},
        )

    records = blackbox.records()
    assert len(records) == 6
    assert [record["seq"] for record in records] == [1, 2, 3, 4, 5, 6]
    assert [record["transition"] for record in records] == [item.value for item in wanted]
    assert all(isinstance(record["transition"], str) for record in records)
    assert [record["ts"] for record in records] == [42.5] * 6
    assert [record["event_id"] for record in records] == [f"e-{index}" for index in range(6)]
    assert [record["round"] for record in records] == list(range(6))
    assert [record["plugin_id"] for record in records] == [f"plugin.{index}" for index in range(6)]
    assert [record["detail"] for record in records] == [{"step": index} for index in range(6)]
    assert set(records[0]) == {
        "seq",
        "ts",
        "kind",
        "event_id",
        "round",
        "plugin_id",
        "transition",
        "detail",
    }
    assert blackbox.stats() == {
        "entries": 6,
        "seq": 6,
        "dropped_overflow": 0,
        "sink_errors": 0,
    }


def test_records_returns_snapshot_that_cannot_mutate_internal_state():
    blackbox = make_blackbox()
    blackbox.record("message", "e-1", 0, "plugin.a", Transition.ENTER, {"reason": "ok"})

    snapshot = blackbox.records()
    assert isinstance(snapshot, tuple)
    snapshot[0]["kind"] = "tampered"
    snapshot[0]["detail"]["reason"] = "tampered"

    internal = blackbox.records()[0]
    assert internal["kind"] == "message"
    assert internal["detail"] == {"reason": "ok"}


def test_ring_buffer_keeps_recent_entries_and_counts_overflow():
    blackbox = make_blackbox(max_entries=3)

    for index in range(5):
        blackbox.record("message", f"e-{index}", 0, "plugin.a", Transition.CRASH)

    records = blackbox.records()
    assert [record["seq"] for record in records] == [3, 4, 5]
    assert [record["event_id"] for record in records] == ["e-2", "e-3", "e-4"]
    assert blackbox.stats() == {
        "entries": 5,
        "seq": 5,
        "dropped_overflow": 2,
        "sink_errors": 0,
    }


def test_max_entries_zero_means_unbounded():
    blackbox = make_blackbox(max_entries=0)
    for index in range(20):
        blackbox.record("message", f"e-{index}", 0, "plugin.a", Transition.RESTART)

    assert len(blackbox.records()) == 20
    assert blackbox.stats()["dropped_overflow"] == 0
    assert blackbox.stats()["entries"] == 20


def test_sink_errors_are_counted_and_records_are_retained():
    calls = []

    def flaky_sink(record):
        calls.append(record)
        raise RuntimeError("disk unavailable")

    blackbox = make_blackbox(sink=flaky_sink)
    blackbox.record("message", "e-1", 0, "plugin.a", Transition.CRASH)
    blackbox.record("message", "e-2", 1, "plugin.b", Transition.CIRCUIT_BREAK)

    assert len(calls) == 2
    assert blackbox.stats() == {
        "entries": 2,
        "seq": 2,
        "dropped_overflow": 0,
        "sink_errors": 2,
    }
    assert [record["seq"] for record in blackbox.records()] == [1, 2]


def test_sink_error_does_not_block_later_records():
    attempts = []

    def once_failing_sink(record):
        attempts.append(record["seq"])
        if record["seq"] == 1:
            raise OSError("first write failed")

    blackbox = make_blackbox(sink=once_failing_sink)
    blackbox.record("message", "e-1", 0, "plugin.a", Transition.RESTART)
    blackbox.record("message", "e-2", 0, "plugin.a", Transition.RESTART)

    assert attempts == [1, 2]
    assert blackbox.stats()["entries"] == 2
    assert blackbox.stats()["sink_errors"] == 1
    assert transitions_of(blackbox) == ["restart", "restart"]


def test_detail_stores_summary_verbatim_but_not_by_reference():
    detail = {"reason": "timeout", "count": 2}
    blackbox = make_blackbox()
    blackbox.record("message", "e-1", 0, "plugin.a", Transition.CRASH, detail)

    detail["reason"] = "mutated"

    record = blackbox.records()[0]
    assert record["detail"] == {"reason": "timeout", "count": 2}
    assert record["detail"] is not detail


def test_record_validates_transition_and_detail():
    blackbox = make_blackbox()
    with pytest.raises(TypeError):
        blackbox.record("message", "e-1", 0, "plugin.a", 123)
    with pytest.raises(TypeError):
        blackbox.record("message", "e-1", 0, "plugin.a", Transition.ENTER, ["not", "dict"])
    assert blackbox.stats()["entries"] == 0


def test_dispatcher_records_enter_and_short_circuit_not_every_handler():
    blackbox = make_blackbox()
    dispatcher = EventDispatcher()
    calls = []

    def first(event):
        calls.append("first")
        return Receipt.CONTINUE

    def stop(event):
        calls.append("stop")
        blackbox.record(event.kind, event.event_id, event.round, "plugin.stop", Transition.SHORT_CIRCUIT)
        return Receipt.SHORT_CIRCUIT

    def never(event):
        calls.append("never")
        return Receipt.CONTINUE

    dispatcher.register("message", "plugin.first", first)
    dispatcher.register("message", "plugin.stop", stop)
    dispatcher.register("message", "plugin.never", never)

    event = Event(event_id="e-1", round=0, kind="message", payload={"text": "hi"})
    blackbox.record(event.kind, event.event_id, event.round, "core", Transition.ENTER)
    outcome = dispatcher.dispatch(event)

    assert calls == ["first", "stop"]
    assert outcome.redispatched is False
    assert transitions_of(blackbox) == ["enter", "short_circuit"]
    assert blackbox.stats()["entries"] == 2


def test_dispatcher_records_redispatch_only_when_guard_allows():
    blackbox = make_blackbox()
    dispatcher = EventDispatcher(guard=RedispatchGuard(max_round=1))
    calls = []

    def requester(event):
        calls.append(("requester", event.round))
        event.payload["step"] = event.payload.get("step", 0) + 1
        if event.round > 0:
            # 能进入 round>0 说明上一轮 guard 已放行，此刻补记那条跃迁。
            blackbox.record(
                event.kind,
                event.event_id,
                event.round - 1,
                "plugin.requester",
                Transition.REDISPATCH,
            )
        return Receipt.REDISPATCH

    def tail(event):
        calls.append(("tail", event.round))
        return Receipt.CONTINUE

    dispatcher.register("message", "plugin.requester", requester)
    dispatcher.register("message", "plugin.tail", tail)

    event = Event(event_id="e-1", round=0, kind="message", payload={"step": 0})
    blackbox.record(event.kind, event.event_id, event.round, "core", Transition.ENTER)
    outcome = dispatcher.dispatch(event)

    # 请求了两次重分发：round 0 被放行，round 1 达到上限被拒，只记一次跃迁。
    assert calls == [("requester", 0), ("requester", 1)]
    assert [item.round for item in outcome.events] == [0, 1]
    assert outcome.redispatched is True
    assert transitions_of(blackbox) == ["enter", "redispatch"]
    assert blackbox.stats()["entries"] == 2


def test_blackbox_entries_unaffected_by_log_sampler_flood():
    clock = FakeClock()
    sampler = LogSampler(budget=10, window=1.0, clock=clock)
    blackbox = make_blackbox()

    for index in range(3):
        blackbox.record("message", f"e-{index}", 0, "plugin.a", Transition.CRASH)

    for _ in range(5000):
        sampler.accept({"level": "INFO"})

    assert sampler.stats()["seen"] == 5000
    assert sampler.stats()["dropped_sample"] > 0
    assert sampler.rate < 1.0
    assert blackbox.stats()["entries"] == 3
    assert len(blackbox.records()) == 3

    # 预算已耗尽后继续记跃迁，一条都不能少。
    for index in range(3, 10):
        blackbox.record("message", f"e-{index}", 0, "plugin.a", Transition.CIRCUIT_BREAK)

    assert blackbox.stats()["entries"] == 10
    assert len(blackbox.records()) == 10
    assert [record["seq"] for record in blackbox.records()] == list(range(1, 11))
