"""磁盘水位线：决议第 5 节第三道闸的另一半。

按磁盘剩余空间百分比分三档，用于收紧日志预算：

- ``normal``：剩余百分比 ``>= low_pct``；
- ``low``：``critical_pct <= 剩余百分比 < low_pct``，采样预算收紧到 50%；
- ``critical``：剩余百分比 ``< critical_pct``，预算为 0，只允许保护级通过。

剩余字节数由注入的 ``free_bytes_fn`` 提供，磁盘总容量由 ``capacity_bytes``
提供，百分比据此计算。测试用假回调切换档位，不碰真实磁盘。
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

__all__ = ["DiskWatermark"]

LEVEL_NORMAL = "normal"
LEVEL_LOW = "low"
LEVEL_CRITICAL = "critical"

_BUDGET_SCALES = {
    LEVEL_NORMAL: 1.0,
    LEVEL_LOW: 0.5,
    LEVEL_CRITICAL: 0.0,
}


def _percentage(name: str, value: float) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"{name} 必须是数字")
    percentage = float(value)
    if not 0.0 <= percentage <= 100.0:
        raise ValueError(f"{name} 必须在 0 到 100 之间")
    return percentage


def _capacity(value: float) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError("capacity_bytes 必须是数字")
    return float(value)


class DiskWatermark:
    """按磁盘剩余百分比给出日志档位与预算缩放系数。

    阈值为闭区间：剩余百分比恰好等于 ``low_pct`` 归 ``normal``，
    恰好等于 ``critical_pct`` 归 ``low``。``capacity_bytes <= 0`` 时
    无法计算百分比，直接按 ``critical`` 处理，绝不除零。
    """

    def __init__(
        self,
        free_bytes_fn: Callable[[], float],
        capacity_bytes: float,
        low_pct: float = 10.0,
        critical_pct: float = 2.0,
    ) -> None:
        if not callable(free_bytes_fn):
            raise TypeError("free_bytes_fn 必须可调用")
        self._free_bytes_fn = free_bytes_fn
        self._capacity_bytes = _capacity(capacity_bytes)
        self._low_pct = _percentage("low_pct", low_pct)
        self._critical_pct = _percentage("critical_pct", critical_pct)
        if self._critical_pct > self._low_pct:
            raise ValueError("critical_pct 不能大于 low_pct")

    @property
    def capacity_bytes(self) -> float:
        return self._capacity_bytes

    @property
    def low_pct(self) -> float:
        return self._low_pct

    @property
    def critical_pct(self) -> float:
        return self._critical_pct

    def remaining_pct(self) -> float:
        """返回磁盘剩余百分比，钳制在 0 到 100；容量非正时为 0。"""
        if self._capacity_bytes <= 0.0:
            return 0.0
        free = float(self._free_bytes_fn())
        if free <= 0.0:
            return 0.0
        if free >= self._capacity_bytes:
            return 100.0
        return free / self._capacity_bytes * 100.0

    def level(self) -> str:
        """返回当前档位：``normal`` / ``low`` / ``critical``。"""
        return self._level_for(self.remaining_pct())

    def budget_scale(self) -> float:
        """给采样器的预算缩放系数：1.0 / 0.5 / 0.0。"""
        return _BUDGET_SCALES[self.level()]

    def allow_noncritical(self) -> bool:
        """非保护级是否仍可放行；只有 ``critical`` 档返回 ``False``。"""
        return self.level() != LEVEL_CRITICAL

    def stats(self) -> dict[str, Any]:
        """返回档位、剩余百分比与联动决策，剩余值只采样一次。"""
        pct = self.remaining_pct()
        level = self._level_for(pct)
        return {
            "level": level,
            "remaining_pct": pct,
            "budget_scale": _BUDGET_SCALES[level],
            "allow_noncritical": level != LEVEL_CRITICAL,
        }

    def _level_for(self, pct: float) -> str:
        if self._capacity_bytes <= 0.0:
            return LEVEL_CRITICAL
        if pct >= self._low_pct:
            return LEVEL_NORMAL
        if pct >= self._critical_pct:
            return LEVEL_LOW
        return LEVEL_CRITICAL
