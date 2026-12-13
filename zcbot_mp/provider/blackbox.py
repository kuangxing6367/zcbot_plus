"""黑匣子记账层：决议第 6 节，只记关键跃迁的低频可靠回溯流。

与高频有损的日志流硬隔离：每条跃迁恒定一次 sink 调用，不查采样预算、
不解析内容、不做路由；有界环形缓冲保证内存有界，溢出量计入
``dropped_overflow``，sink 失败计入 ``sink_errors``，丢失量始终可见。
"""

from __future__ import annotations

import copy
import time
from collections import deque
from collections.abc import Callable
from enum import Enum
from typing import Any

__all__ = ["BlackBox", "Transition"]


class Transition(str, Enum):
    """事件身份跃迁点；字符串值可直接落盘或上报。"""

    ENTER = "enter"
    SHORT_CIRCUIT = "short_circuit"
    REDISPATCH = "redispatch"
    CRASH = "crash"
    RESTART = "restart"
    CIRCUIT_BREAK = "circuit_break"


class BlackBox:
    """只记关键跃迁的低频记账层。

    - 每次 :meth:`record` 只构造一条固定字段记录并调用 sink 一次；
    - 不读取采样器、不检查 budget，日志洪泛不会让跃迁丢失；
    - ``max_entries > 0`` 时按环形缓冲只保留最近 N 条，旧条计入溢出指标；
    - sink 抛异常不重试、不中断记账，只累加 ``sink_errors``。
    """

    def __init__(
        self,
        sink: Callable[[dict[str, Any]], None],
        *,
        clock: Callable[[], float] = time.monotonic,
        max_entries: int = 0,
    ) -> None:
        if not callable(sink):
            raise TypeError("sink 必须可调用")
        if not callable(clock):
            raise TypeError("clock 必须可调用")
        if isinstance(max_entries, bool) or not isinstance(max_entries, int):
            raise TypeError("max_entries 必须是 int")
        if max_entries < 0:
            raise ValueError("max_entries 必须大于等于 0")

        self._sink = sink
        self._clock = clock
        self._max_entries = max_entries
        self._buffer: deque[dict[str, Any]] = deque()
        self._seq = 0
        self._entries = 0
        self._dropped_overflow = 0
        self._sink_errors = 0

    def record(
        self,
        kind: str,
        event_id: str,
        round: int,
        plugin_id: str,
        transition: Transition | str,
        detail: dict[str, Any] | None = None,
    ) -> None:
        """记录一条关键跃迁；一条跃迁只调 sink 一次。

        ``detail`` 只放摘要，禁止塞正文或大对象，是否精简由调用方负责。
        """
        if not isinstance(kind, str) or not kind:
            raise ValueError("kind 必须是非空 str")
        if not isinstance(event_id, str) or not event_id:
            raise ValueError("event_id 必须是非空 str")
        if isinstance(round, bool) or not isinstance(round, int) or round < 0:
            raise ValueError(f"round 必须是非负 int，实际为 {round!r}")
        if not isinstance(plugin_id, str) or not plugin_id:
            raise ValueError("plugin_id 必须是非空 str")
        transition_value = self._transition_value(transition)
        if detail is not None and not isinstance(detail, dict):
            raise TypeError("detail 必须是 dict 或 None")

        self._seq += 1
        record: dict[str, Any] = {
            "seq": self._seq,
            "ts": float(self._clock()),
            "kind": kind,
            "event_id": event_id,
            "round": round,
            "plugin_id": plugin_id,
            "transition": transition_value,
            "detail": copy.deepcopy(detail),
        }

        if self._max_entries and len(self._buffer) >= self._max_entries:
            self._buffer.popleft()
            self._dropped_overflow += 1
        self._buffer.append(record)
        self._entries += 1

        try:
            self._sink(self._snapshot(record))
        except Exception:
            # 不重试、不静默：失败量通过 stats() 的 sink_errors 暴露。
            self._sink_errors += 1

    def records(self) -> tuple[dict[str, Any], ...]:
        """返回当前缓冲的只读快照；外部修改不影响内部记录。"""
        return tuple(self._snapshot(record) for record in self._buffer)

    def stats(self) -> dict[str, int]:
        """返回累计指标：真实记录数、当前序号、溢出丢弃数、sink 失败数。"""
        return {
            "entries": self._entries,
            "seq": self._seq,
            "dropped_overflow": self._dropped_overflow,
            "sink_errors": self._sink_errors,
        }

    @staticmethod
    def _transition_value(transition: Transition | str) -> str:
        if isinstance(transition, Transition):
            return transition.value
        if isinstance(transition, str) and transition:
            return transition
        raise TypeError("transition 必须是 Transition 或非空 str")

    @staticmethod
    def _snapshot(record: dict[str, Any]) -> dict[str, Any]:
        snapshot = dict(record)
        snapshot["detail"] = copy.deepcopy(record["detail"])
        return snapshot
