"""有界队列 + spool 兜底验收用例：全部使用 tmp_path，无仓库残留。"""

import json

import pytest

from zcbot_plus.provider import BoundedLogQueue, LogSampler
from zcbot_plus.sdk import Context, PluginManifest


def test_fifo_within_capacity(tmp_path):
    spool = tmp_path / "spool.jsonl"
    queue = BoundedLogQueue(capacity=5, spool_path=spool)
    records = [{"level": "INFO", "i": i} for i in range(5)]

    for record in records:
        assert queue.push(record) is True
        assert queue.size <= 5

    assert queue.size == 5
    assert queue.spooled == 0
    assert queue.dropped_full == 0
    assert queue.pending_spool == 0
    assert not spool.exists()

    popped = [queue.pop() for _ in range(5)]
    assert popped == records
    assert queue.size == 0
    assert queue.pop() is None


def test_full_queue_routes_normal_and_protected(tmp_path):
    spool = tmp_path / "spool.jsonl"
    queue = BoundedLogQueue(capacity=2, spool_path=spool)
    assert queue.push({"level": "DEBUG", "i": 1}) is True
    assert queue.push({"level": "INFO", "i": 2}) is True

    dropped = {"level": "INFO", "i": 3}
    assert queue.push(dropped) is False
    assert queue.dropped_full == 1
    assert queue.spooled == 0
    assert queue.size == 2
    assert queue.pending_spool == 0
    assert not spool.exists()

    protected = {"level": "ERROR", "i": 4}
    assert queue.push(protected) is True
    assert queue.spooled == 1
    assert queue.dropped_full == 1
    assert queue.size == 2
    assert queue.pending_spool == 1

    lines = spool.read_text(encoding="utf-8").splitlines()
    assert [json.loads(line) for line in lines] == [protected]


def test_memory_size_never_exceeds_capacity(tmp_path):
    queue = BoundedLogQueue(capacity=3, spool_path=tmp_path / "spool.jsonl")
    total = 200

    for i in range(total):
        level = "ERROR" if i % 2 == 0 else "INFO"
        queue.push({"level": level, "i": i})
        assert queue.size <= 3

    assert queue.size == 3
    assert queue.spooled + queue.dropped_full == total - queue.size
    assert queue.pending_spool == queue.spooled
    assert queue.stats() == {
        "size": queue.size,
        "spooled": queue.spooled,
        "dropped_full": queue.dropped_full,
        "spool_errors": queue.spool_errors,
        "pending_spool": queue.pending_spool,
    }


def test_zero_capacity_spools_protected_and_drops_normal(tmp_path):
    queue = BoundedLogQueue(capacity=0, spool_path=tmp_path / "spool.jsonl")

    assert queue.push({"level": "INFO"}) is False
    assert queue.push({"level": "ERROR"}) is True
    assert queue.size == 0
    assert queue.dropped_full == 1
    assert queue.spooled == 1
    assert queue.pending_spool == 1


def test_spool_write_failure_is_visible(tmp_path):
    summaries = []
    # 传入目录而不是文件，保证写盘失败。
    queue = BoundedLogQueue(capacity=1, spool_path=tmp_path, sink=summaries.append)
    assert queue.push({"level": "INFO", "i": 0}) is True

    assert queue.push({"level": "ERROR", "i": 1}) is False
    assert queue.spool_errors == 1
    assert queue.spooled == 0
    assert queue.dropped_full == 0
    assert queue.size == 1
    assert queue.pending_spool == 0
    assert len(summaries) == 1
    assert summaries[0]["level"] == "ERROR"
    assert summaries[0]["record_level"] == "ERROR"


def test_spool_replay_order_and_dedup(tmp_path):
    spool = tmp_path / "spool.jsonl"
    queue = BoundedLogQueue(capacity=2, spool_path=spool)

    first = [{"level": "INFO", "i": 0}, {"level": "INFO", "i": 1}]
    for record in first:
        assert queue.push(record) is True

    overflow = [
        {"level": "ERROR", "i": "e0"},
        {"level": "WARN", "i": "e1"},
    ]
    for record in overflow:
        assert queue.push(record) is True

    assert [queue.pop(), queue.pop()] == first

    memory = [{"level": "DEBUG", "i": "m0"}, {"level": "DEBUG", "i": "m1"}]
    for record in memory:
        assert queue.push(record) is True

    assert queue.pending_spool == 2
    replayed = list(queue.drain_spool())
    assert replayed == overflow
    # 游标已前进：未 ack 前重复 drain 也不会重复产出。
    assert list(queue.drain_spool()) == []

    assert queue.ack_spool(2) == 2
    assert queue.pending_spool == 0
    assert list(queue.drain_spool()) == []

    drained_memory = []
    while (record := queue.pop()) is not None:
        drained_memory.append(record)
    # spool 中更早的溢出记录必须先于内存队列现存内容。
    assert replayed + drained_memory == overflow + memory


def test_existing_spool_is_recoverable(tmp_path):
    spool = tmp_path / "spool.jsonl"
    records = [{"level": "ERROR", "i": 0}, {"level": "WARN", "i": 1}]
    spool.write_text(
        "".join(json.dumps(record, ensure_ascii=False) + "\n" for record in records),
        encoding="utf-8",
    )

    queue = BoundedLogQueue(capacity=2, spool_path=spool)
    assert queue.pending_spool == 2
    assert list(queue.drain_spool()) == records
    assert queue.clear_spool() == 2
    assert queue.pending_spool == 0
    assert list(queue.drain_spool()) == []


def test_sampler_and_bounded_queue_join(tmp_path):
    sampler = LogSampler(budget=10, window=10**9, clock=lambda: 0.0)
    queue = BoundedLogQueue(capacity=5, spool_path=tmp_path / "spool.jsonl")

    def sink(record):
        if sampler.accept(record):
            queue.push(record)

    ctx = Context(PluginManifest(name="flood", api_version="v1"), log_sink=sink)

    for _ in range(500):
        ctx.log("INFO", "flood")
    for _ in range(3):
        ctx.log("ERROR", "boom")
    for _ in range(2):
        ctx.log("WARN", "careful")

    assert sampler.seen == 505
    assert sampler.dropped_sample > 0
    assert sampler.seen == sampler.accepted + sampler.dropped_sample

    # 采样率在浮点边界可能多放行一条，用实际放行数推导队列指标。
    normal_accepted = sampler.accepted - 5  # 3 ERROR + 2 WARN 为保护级
    assert 10 <= normal_accepted <= 12
    assert queue.size == 5
    assert queue.dropped_full == normal_accepted - queue.size
    assert queue.spooled == 5
    assert queue.pending_spool == 5
    assert queue.spooled + queue.dropped_full == sampler.accepted - queue.size

    levels = [record["level"] for record in queue.drain_spool()]
    assert levels == ["ERROR", "ERROR", "ERROR", "WARN", "WARN"]


@pytest.mark.parametrize("capacity", [-1, 1.5, True, "3"])
def test_rejects_invalid_capacity(capacity):
    with pytest.raises((TypeError, ValueError)):
        BoundedLogQueue(capacity=capacity)


def test_rejects_invalid_protected_clock_and_input():
    with pytest.raises(TypeError):
        BoundedLogQueue(protected="ERROR")
    with pytest.raises(TypeError):
        BoundedLogQueue(protected=[1])
    with pytest.raises(TypeError):
        BoundedLogQueue(clock=123)  # type: ignore[arg-type]

    queue = BoundedLogQueue()
    with pytest.raises(TypeError):
        queue.push("not-a-dict")  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        queue.ack_spool(True)
