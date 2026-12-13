"""日志分级采样器验收用例：假时钟、确定性、无 sleep。"""

import pytest

from zcbot_plus.provider import LogSampler
from zcbot_plus.sdk import Context, PluginManifest


class FakeClock:
    def __init__(self, now: float = 0.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


def make_sampler(budget=2000, window=1.0, protected=None, clock=None):
    return LogSampler(
        budget=budget,
        window=window,
        protected=protected,
        clock=clock or FakeClock(),
    )


def test_low_traffic_allows_everything():
    sampler = make_sampler(budget=100)
    for _ in range(100):
        assert sampler.accept({"level": "INFO"}) is True
    assert sampler.stats() == {"seen": 100, "accepted": 100, "dropped_sample": 0}
    assert sampler.window_stats() == {
        "seen": 100,
        "accepted": 100,
        "dropped_sample": 0,
        "actual": 100,
    }


def test_flood_is_sampled_near_budget():
    budget = 50
    clock = FakeClock()
    sampler = make_sampler(budget=budget, clock=clock)

    results = [sampler.accept({"level": "DEBUG"}) for _ in range(budget * 10)]

    assert sum(results) == sampler.accepted
    assert budget * 0.8 <= sampler.accepted <= budget * 1.2
    assert sampler.dropped_sample > 0
    assert sampler.seen == sampler.accepted + sampler.dropped_sample
    assert sampler.seen == budget * 10


def test_protected_levels_always_pass_without_using_budget():
    budget = 5
    clock = FakeClock()
    sampler = make_sampler(budget=budget, clock=clock)

    # 先灌满普通级预算。
    for _ in range(budget * 4):
        sampler.accept({"level": "INFO"})
    normal_accepted = sampler.accepted
    normal_dropped = sampler.dropped_sample
    assert normal_accepted == budget
    assert normal_dropped == budget * 3

    for level in ("ERROR", "WARN", "AUDIT"):
        assert sampler.accept({"level": level}) is True

    assert sampler.accepted == normal_accepted + 3
    assert sampler.dropped_sample == normal_dropped
    assert sampler.seen == sampler.accepted + sampler.dropped_sample


def test_protected_records_do_not_consume_future_budget():
    budget = 3
    clock = FakeClock()
    sampler = make_sampler(budget=budget, clock=clock)

    for _ in range(20):
        assert sampler.accept({"level": "WARN"}) is True

    for _ in range(budget):
        assert sampler.accept({"level": "INFO"}) is True
    assert sampler.window_stats()["actual"] == budget
    assert sampler.accept({"level": "INFO"}) is False


def test_custom_protected_levels():
    budget = 3
    clock = FakeClock()
    sampler = make_sampler(budget=budget, protected={"INFO"}, clock=clock)

    for _ in range(budget * 10):
        assert sampler.accept({"level": "INFO"}) is True
    assert sampler.dropped_sample == 0

    for _ in range(budget * 4):
        sampler.accept({"level": "DEBUG"})
    assert sampler.window_stats()["actual"] == budget * 4
    assert sampler.stats()["dropped_sample"] == budget * 3


def test_window_reset_after_clock_advances():
    budget = 4
    clock = FakeClock(0.0)
    sampler = make_sampler(budget=budget, window=2.0, clock=clock)

    for _ in range(budget * 2):
        sampler.accept({"level": "INFO"})
    assert sampler.window_stats() == {
        "seen": budget * 2,
        "accepted": budget,
        "dropped_sample": budget,
        "actual": budget * 2,
    }

    clock.now = 2.5
    assert sampler.accept({"level": "INFO"}) is True
    assert sampler.window_stats() == {
        "seen": 1,
        "accepted": 1,
        "dropped_sample": 0,
        "actual": 1,
    }

    for _ in range(budget):
        sampler.accept({"level": "INFO"})
    assert sampler.window_stats()["accepted"] == budget
    assert sampler.window_stats()["seen"] == budget + 1
    assert sampler.stats()["seen"] == budget * 3 + 1


def test_clock_rollback_does_not_credit_time():
    budget = 2
    clock = FakeClock(100.0)
    sampler = make_sampler(budget=budget, window=1.0, clock=clock)

    for _ in range(budget * 3):
        sampler.accept({"level": "INFO"})
    assert sampler.window_stats()["seen"] == budget * 3

    # 回退到 50：按 0 处理，不重置窗口、不出现负计数。
    clock.now = 50.0
    assert sampler.accept({"level": "INFO"}) is False
    assert sampler.window_stats()["seen"] == budget * 3 + 1
    assert sampler.window_stats()["actual"] == budget * 3 + 1

    # 距离原窗口起点仍不足 window，继续不重置。
    clock.now = 100.5
    sampler.accept({"level": "INFO"})
    assert sampler.window_stats()["seen"] == budget * 3 + 2

    # 距离原窗口起点满 window，正常开新窗口。
    clock.now = 101.0
    assert sampler.accept({"level": "INFO"}) is True
    assert sampler.window_stats()["seen"] == 1
    assert sampler.window_stats()["accepted"] == 1


@pytest.mark.parametrize(
    "kwargs",
    [
        {"budget": 0},
        {"budget": -1},
        {"budget": True},
        {"window": 0},
        {"window": -1},
        {"window": True},
    ],
)
def test_rejects_invalid_limits(kwargs):
    with pytest.raises((TypeError, ValueError)):
        LogSampler(**kwargs)


def test_rejects_bad_record_and_clock():
    sampler = make_sampler()
    with pytest.raises(TypeError):
        sampler.accept("not-a-dict")
    with pytest.raises(TypeError):
        LogSampler(clock=123)  # type: ignore[arg-type]


def test_sampling_is_deterministic():
    levels = ["INFO", "DEBUG", "ERROR", "INFO", "WARN", "INFO"] * 20
    clock_a = FakeClock()
    clock_b = FakeClock()
    sampler_a = make_sampler(budget=7, clock=clock_a)
    sampler_b = make_sampler(budget=7, clock=clock_b)

    first = [sampler_a.accept({"level": level}) for level in levels]
    second = [sampler_b.accept({"level": level}) for level in levels]

    assert first == second
    assert sampler_a.stats() == sampler_b.stats()


def test_context_log_joins_sampler():
    budget = 10
    clock = FakeClock()
    sampler = make_sampler(budget=budget, clock=clock)
    records = []

    def sink(record):
        if sampler.accept(record):
            records.append(record)

    ctx = Context(PluginManifest(name="echo", api_version="v1"), log_sink=sink)

    for _ in range(budget * 10):
        ctx.log("INFO", "flood")
    normal = [record for record in records if record["level"] == "INFO"]
    assert budget * 0.8 <= len(normal) <= budget * 1.2

    ctx.log("ERROR", "boom")
    ctx.log("WARN", "careful")

    levels = [record["level"] for record in records]
    assert levels.count("ERROR") == 1
    assert levels.count("WARN") == 1
    assert sampler.dropped_sample > 0
    assert sampler.seen == sampler.accepted + sampler.dropped_sample
