"""磁盘水位线验收用例：假磁盘回调，不碰真实磁盘、不 sleep。"""

import pytest

from zcbot_plus.provider import BoundedLogQueue, DiskWatermark, LogSampler


class FakeClock:
    def __init__(self, now: float = 0.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


class FakeDisk:
    """可改剩余字节数的假磁盘。"""

    def __init__(self, free: float, capacity: float = 1000.0) -> None:
        self.free = free
        self.capacity = capacity

    def __call__(self) -> float:
        return self.free


def make_watermark(
    free: float,
    *,
    capacity: float = 1000.0,
    low_pct: float = 10.0,
    critical_pct: float = 2.0,
) -> DiskWatermark:
    return DiskWatermark(
        free_bytes_fn=FakeDisk(free, capacity),
        capacity_bytes=capacity,
        low_pct=low_pct,
        critical_pct=critical_pct,
    )


@pytest.mark.parametrize(
    ("free", "expected"),
    [
        (1000.0, "normal"),
        (100.0, "normal"),
        (99.0, "low"),
        (20.0, "low"),
        (19.0, "critical"),
        (0.0, "critical"),
    ],
)
def test_level_boundaries_are_closed(free: float, expected: str):
    assert make_watermark(free).level() == expected


def test_free_above_capacity_is_clamped_to_normal():
    assert make_watermark(2000.0).remaining_pct() == 100.0
    assert make_watermark(2000.0).level() == "normal"


def test_negative_free_is_critical():
    watermark = make_watermark(-1.0)

    assert watermark.remaining_pct() == 0.0
    assert watermark.level() == "critical"


@pytest.mark.parametrize(
    ("free", "scale", "allow_noncritical"),
    [
        (500.0, 1.0, True),
        (50.0, 0.5, True),
        (10.0, 0.0, False),
    ],
)
def test_budget_scale_and_noncritical_gate(
    free: float, scale: float, allow_noncritical: bool
):
    watermark = make_watermark(free)

    assert watermark.budget_scale() == scale
    assert watermark.allow_noncritical() is allow_noncritical
    assert watermark.stats() == {
        "level": watermark.level(),
        "remaining_pct": watermark.remaining_pct(),
        "budget_scale": scale,
        "allow_noncritical": allow_noncritical,
    }


@pytest.mark.parametrize("capacity", [0.0, -1000.0])
def test_non_positive_capacity_is_critical_without_zero_division(capacity: float):
    watermark = DiskWatermark(lambda: 0.0, capacity)

    assert watermark.remaining_pct() == 0.0
    assert watermark.level() == "critical"
    assert watermark.budget_scale() == 0.0
    assert watermark.allow_noncritical() is False


def test_level_follows_disk_changes():
    disk = FakeDisk(500.0)
    watermark = DiskWatermark(disk, 1000.0)

    assert watermark.level() == "normal"
    disk.free = 50.0
    assert watermark.level() == "low"
    disk.free = 10.0
    assert watermark.level() == "critical"
    disk.free = 800.0
    assert watermark.level() == "normal"


def test_custom_thresholds():
    # 30% 恰好等于临界阈值，按闭区间归 low；29.9% 才落入 critical。
    assert make_watermark(300.0, low_pct=50.0, critical_pct=30.0).level() == "low"
    assert (
        make_watermark(299.0, low_pct=50.0, critical_pct=30.0).level()
        == "critical"
    )


def test_invalid_arguments_are_rejected():
    with pytest.raises(TypeError):
        DiskWatermark(None, 1000.0)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        DiskWatermark(lambda: 0.0, True)
    with pytest.raises(ValueError):
        DiskWatermark(lambda: 0.0, 1000.0, low_pct=101)
    with pytest.raises(ValueError):
        DiskWatermark(lambda: 0.0, 1000.0, low_pct=2, critical_pct=10)
    with pytest.raises(ValueError):
        DiskWatermark(lambda: 0.0, 1000.0, critical_pct=-1)


def test_low_watermark_tightens_sampler_budget():
    normal = make_watermark(500.0)
    low = make_watermark(50.0)
    assert normal.level() == "normal"
    assert low.level() == "low"

    base_budget = 40
    normal_sampler = LogSampler(
        budget=base_budget * normal.budget_scale(),
        clock=FakeClock(),
    )
    low_sampler = LogSampler(
        budget=base_budget * low.budget_scale(),
        clock=FakeClock(),
    )

    normal_accepted = sum(
        normal_sampler.accept({"level": "INFO"}) for _ in range(400)
    )
    low_accepted = sum(low_sampler.accept({"level": "INFO"}) for _ in range(400))

    assert base_budget - 1 <= normal_accepted <= base_budget + 1
    assert base_budget // 2 - 1 <= low_accepted <= base_budget // 2 + 1
    assert low_accepted < normal_accepted
    assert low_sampler.dropped_sample == 400 - low_accepted


def test_critical_watermark_only_lets_protected_records_into_queue():
    watermark = make_watermark(10.0)
    assert watermark.level() == "critical"
    assert watermark.allow_noncritical() is False

    queue = BoundedLogQueue(capacity=8)
    protected = {"ERROR", "WARN", "AUDIT"}
    records = [
        {"level": "DEBUG"},
        {"level": "INFO"},
        {"level": "ERROR"},
        {"level": "WARN"},
        {"level": "AUDIT"},
        {"level": "INFO"},
    ]
    for record in records:
        if watermark.allow_noncritical() or record["level"] in protected:
            queue.push(record)

    assert queue.size == 3
    drained = []
    while (record := queue.pop()) is not None:
        drained.append(record["level"])
    assert drained == ["ERROR", "WARN", "AUDIT"]
