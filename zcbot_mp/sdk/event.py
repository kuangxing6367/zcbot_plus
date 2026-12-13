"""事件对象与重分发身份键。

事件身份由 Core 赋予，插件侧只读；重分发去重键为
(event_id, round, plugin_id)，最大轮次由 :class:`RedispatchGuard` 约束。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

__all__ = ["Event", "RedispatchGuard", "RedispatchKey"]


@dataclass(frozen=True)
class Event:
    """交给插件 handler 的只读事件。"""

    event_id: str
    round: int
    kind: str
    payload: Any = None

    def __post_init__(self) -> None:
        if not isinstance(self.event_id, str) or not self.event_id:
            raise ValueError("event_id 必须是非空 str")
        if isinstance(self.round, bool) or not isinstance(self.round, int) or self.round < 0:
            raise ValueError(f"round 必须是非负 int，实际为 {self.round!r}")
        if not isinstance(self.kind, str) or not self.kind:
            raise ValueError("kind 必须是非空 str")


@dataclass(frozen=True)
class RedispatchKey:
    """一次重分发的唯一身份：(event_id, round, plugin_id)。"""

    event_id: str
    round: int
    plugin_id: str


@dataclass
class RedispatchGuard:
    """重分发去重与轮次上限。Core 持有，插件通过 ctx 间接触发。"""

    max_round: int = 3
    seen: set[RedispatchKey] = field(default_factory=set)

    def __post_init__(self) -> None:
        if isinstance(self.max_round, bool) or not isinstance(self.max_round, int) or self.max_round < 1:
            raise ValueError(f"max_round 必须是正整数，实际为 {self.max_round!r}")

    @staticmethod
    def key_of(event: Event, plugin_id: str) -> RedispatchKey:
        return RedispatchKey(event.event_id, event.round, plugin_id)

    def is_replay(self, event: Event, plugin_id: str) -> bool:
        """该 (event_id, round, plugin_id) 是否已放行过。"""
        return self.key_of(event, plugin_id) in self.seen

    def exceeds_round(self, event: Event) -> bool:
        """轮次是否已达到上限。"""
        return event.round >= self.max_round

    def allow(self, event: Event, plugin_id: str) -> bool:
        """判定并登记一次重分发；超限或重复返回 False 且不登记。"""
        if self.exceeds_round(event) or self.is_replay(event, plugin_id):
            return False
        self.seen.add(self.key_of(event, plugin_id))
        return True
