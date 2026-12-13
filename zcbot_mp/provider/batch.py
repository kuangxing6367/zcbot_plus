"""日志攒批写：决议第 5 节第三道闸的一半。

把"每条日志一次 write"改成"整批一次 write"，减少落盘次数，避免慢盘被
高频小写敲死。攒够 ``batch_size`` 条立即写；未满批由 ``tick`` 在距上次写
超过 ``flush_interval`` 毫秒后写出；``flush`` 用于关闭收尾强制写出。

真正的落盘动作由注入的 ``sink`` 完成，时钟也由构造参数注入。测试可用
假 sink 与假时钟，本模块不碰真实文件、socket 或网络。
"""

from __future__ import annotations

import time
from collections.abc import Callable
from typing import Any

__all__ = ["BatchWriter"]

DEFAULT_BATCH_SIZE = 256
DEFAULT_FLUSH_INTERVAL_MS = 200.0


def _positive_int(name: str, value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} 必须是整数")
    if value <= 0:
        raise ValueError(f"{name} 必须大于 0")
    return value


def _non_negative_number(name: str, value: float) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"{name} 必须是数字")
    if value < 0:
        raise ValueError(f"{name} 不能为负数")
    return float(value)


class BatchWriter:
    """把日志记录攒成批、整批交给 ``sink`` 一次写出的攒批器。

    - ``feed`` 达到 ``batch_size`` 时立即写出整批；
    - ``tick`` 按注入时钟检查距上次写是否已过 ``flush_interval`` 毫秒，
      到期才写当前未满批；
    - ``flush`` 无条件写出当前批，空批不会调用 ``sink``；
    - 写出成功后清空当前批并累计指标，同一批不会重复写。

    ``sink`` 收到的列表是当前批的副本，调用方修改它不会影响内部状态；
    ``sink`` 抛异常时当前批保留在内部，异常向上传播。
    """

    def __init__(
        self,
        sink: Callable[[list[dict[str, Any]]], None],
        batch_size: int = DEFAULT_BATCH_SIZE,
        flush_interval: float = DEFAULT_FLUSH_INTERVAL_MS,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if not callable(sink):
            raise TypeError("sink 必须可调用")
        if not callable(clock):
            raise TypeError("clock 必须可调用")
        self._sink = sink
        self._batch_size = _positive_int("batch_size", batch_size)
        self._flush_interval = (
            _non_negative_number("flush_interval", flush_interval) / 1000.0
        )
        self._clock = clock

        self._pending: list[dict[str, Any]] = []
        self._batches = 0
        self._written = 0
        self._max_batch_seen = 0
        self._last_write = float(clock())

    @property
    def batch_size(self) -> int:
        return self._batch_size

    @property
    def flush_interval_ms(self) -> float:
        return self._flush_interval * 1000.0

    @property
    def batches(self) -> int:
        """累计写批次。"""
        return self._batches

    @property
    def written(self) -> int:
        """累计写出记录数，恒等于各批条数之和。"""
        return self._written

    @property
    def pending(self) -> int:
        """当前批内尚未写出的记录数。"""
        return len(self._pending)

    @property
    def max_batch_seen(self) -> int:
        """单批最大条数，用于证明确实攒批而非逐条写。"""
        return self._max_batch_seen

    def stats(self) -> dict[str, int]:
        """返回攒批指标，恒有 ``written == sum of batch sizes``。"""
        return {
            "batches": self._batches,
            "written": self._written,
            "pending": len(self._pending),
            "max_batch_seen": self._max_batch_seen,
        }

    def feed(self, record: dict[str, Any]) -> None:
        """加入一条记录；达到 ``batch_size`` 时立即写出整批。"""
        if not isinstance(record, dict):
            raise TypeError("record 必须是 dict")
        self._pending.append(record)
        if len(self._pending) >= self._batch_size:
            self._write_pending()

    def tick(self, now: float | None = None) -> int:
        """到期则写出当前未满批并返回条数，否则返回 0。

        ``now`` 缺省时读取注入时钟。计时基准是"上次写"而非"本批开始"，
        因此积压后首次 ``tick`` 会立即写出。
        """
        current = float(self._clock() if now is None else now)
        if not self._pending:
            return 0
        if current - self._last_write < self._flush_interval:
            return 0
        return self._write_pending(current)

    def flush(self) -> int:
        """强制写出当前批并返回条数；空批返回 0 且不调用 ``sink``。"""
        return self._write_pending()

    def _write_pending(self, now: float | None = None) -> int:
        if not self._pending:
            return 0
        batch = list(self._pending)
        self._sink(batch)
        self._pending.clear()

        size = len(batch)
        self._batches += 1
        self._written += size
        self._max_batch_seen = max(self._max_batch_seen, size)
        self._last_write = float(self._clock() if now is None else now)
        return size
