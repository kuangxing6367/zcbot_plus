"""攒批写验收用例：假时钟、假 sink，无 sleep、不碰真实磁盘。"""

import pytest

from zcbot_plus.provider import BatchWriter


class FakeClock:
    def __init__(self, now: float = 0.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


def make_writer(
    batches: list[list[dict]],
    *,
    batch_size: int = 4,
    flush_interval: float = 200.0,
    clock: FakeClock | None = None,
) -> BatchWriter:
    return BatchWriter(
        sink=batches.append,
        batch_size=batch_size,
        flush_interval=flush_interval,
        clock=clock or FakeClock(),
    )


def test_feed_splits_into_batches_of_batch_size():
    batches: list[list[dict]] = []
    writer = make_writer(batches, batch_size=4)

    for seq in range(10):
        writer.feed({"seq": seq})

    # 末尾两条未满批，收尾 flush 后总批数才是 ceil(10 / 4)。
    assert writer.pending == 2
    assert writer.flush() == 2
    assert len(batches) == 3
    assert [len(batch) for batch in batches] == [4, 4, 2]
    assert [record["seq"] for batch in batches for record in batch] == list(range(10))
    assert writer.batches == 3
    assert writer.written == 10
    assert writer.pending == 0
    assert writer.max_batch_seen == 4
    assert writer.stats() == {
        "batches": 3,
        "written": 10,
        "pending": 0,
        "max_batch_seen": 4,
    }


def test_feed_below_batch_size_does_not_write():
    batches: list[list[dict]] = []
    writer = make_writer(batches, batch_size=4)

    for seq in range(3):
        writer.feed({"seq": seq})

    assert batches == []
    assert writer.batches == 0
    assert writer.written == 0
    assert writer.pending == 3


def test_exact_multiple_leaves_no_partial_batch():
    batches: list[list[dict]] = []
    writer = make_writer(batches, batch_size=4)

    for seq in range(8):
        writer.feed({"seq": seq})

    assert [len(batch) for batch in batches] == [4, 4]
    assert writer.pending == 0
    assert writer.max_batch_seen == 4


def test_tick_flushes_partial_batch_after_interval():
    clock = FakeClock(1000.0)
    batches: list[list[dict]] = []
    writer = make_writer(batches, batch_size=4, flush_interval=200.0, clock=clock)

    writer.feed({"seq": 0})
    writer.feed({"seq": 1})

    assert writer.tick() == 0
    clock.now = 1000.199
    assert writer.tick() == 0
    assert batches == []

    clock.now = 1000.2
    assert writer.tick() == 2
    assert [len(batch) for batch in batches] == [2]
    assert writer.written == 2
    assert writer.pending == 0

    clock.now = 1001.0
    assert writer.tick() == 0
    assert len(batches) == 1


def test_tick_with_explicit_now_uses_given_time():
    clock = FakeClock(0.0)
    batches: list[list[dict]] = []
    writer = make_writer(batches, batch_size=4, flush_interval=100.0, clock=clock)

    writer.feed({"seq": 0})
    assert writer.tick(0.099) == 0
    assert writer.tick(0.1) == 1
    assert clock.now == 0.0


def test_flush_forces_write_and_does_not_repeat():
    batches: list[list[dict]] = []
    writer = make_writer(batches, batch_size=4)

    writer.feed({"seq": 0})
    writer.feed({"seq": 1})

    assert writer.flush() == 2
    assert [len(batch) for batch in batches] == [2]
    assert writer.flush() == 0
    assert len(batches) == 1
    assert writer.written == 2
    assert writer.max_batch_seen == 2


def test_empty_pending_never_calls_sink():
    calls: list[list[dict]] = []
    writer = BatchWriter(sink=calls.append, batch_size=4, clock=FakeClock())

    assert writer.tick() == 0
    assert writer.tick(now=10_000.0) == 0
    assert writer.flush() == 0
    assert calls == []
    assert writer.batches == 0


def test_sink_gets_a_copy_of_the_batch():
    batches: list[list[dict]] = []
    writer = make_writer(batches, batch_size=4)

    writer.feed({"seq": 0})
    writer.feed({"seq": 1})
    writer.flush()

    first_batch = batches[0]
    writer.feed({"seq": 2})
    assert [record["seq"] for record in first_batch] == [0, 1]
    assert writer.pending == 1


def test_invalid_arguments_are_rejected():
    with pytest.raises(TypeError):
        BatchWriter(sink=None)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        BatchWriter(sink=lambda batch: None, batch_size=True)
    with pytest.raises(ValueError):
        BatchWriter(sink=lambda batch: None, batch_size=0)
    with pytest.raises(ValueError):
        BatchWriter(sink=lambda batch: None, flush_interval=-1)
