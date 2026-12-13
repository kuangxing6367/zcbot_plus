"""日志分级采样器：决议第 5 节的第一道闸。

按窗口内普通级到达量计算放行比例，保护级永不采样。采样判定完全确定性，
不使用 ``random`` 或真实系统时间；时钟由构造参数注入，便于测试推进窗口。
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterable
from typing import Any

__all__ = ["LogSampler"]

DEFAULT_PROTECTED = frozenset({"ERROR", "WARN", "AUDIT"})


def _positive_number(name: str, value: float) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"{name} 必须是数字")
    if value <= 0:
        raise ValueError(f"{name} 必须大于 0")
    return float(value)


class LogSampler:
    """滑动窗口日志采样器。

    - 保护级一律放行，且不占用普通级预算；
    - 普通级按 ``rate = min(1, budget / actual)`` 放行；
    - ``actual`` 是当前窗口内已到达的普通级条数，``actual == 0`` 时 ``rate = 1``；
    - 放行额度按 ``actual * rate`` 确定，给定输入序列结果唯一。
    """

    def __init__(
        self,
        budget: float = 2000,
        window: float = 1.0,
        protected: Iterable[str] | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._budget = _positive_number("budget", budget)
        self._window = _positive_number("window", window)
        if protected is None:
            levels = DEFAULT_PROTECTED
        elif isinstance(protected, str):
            raise TypeError("protected 必须是级别字符串的可迭代对象，不能是单个字符串")
        else:
            levels = frozenset(protected)
            if any(not isinstance(level, str) for level in levels):
                raise TypeError("protected 中的级别必须是字符串")
        if not callable(clock):
            raise TypeError("clock 必须可调用")
        self._protected = levels
        self._clock = clock

        self._window_start: float | None = None
        self._seen = 0
        self._accepted = 0

        self._window_seen = 0
        self._window_accepted = 0
        self._window_actual = 0
        self._window_normal_accepted = 0

    @property
    def seen(self) -> int:
        """累计到达条数（含保护级）。"""
        return self._seen

    @property
    def accepted(self) -> int:
        """累计放行条数（含保护级）。"""
        return self._accepted

    @property
    def dropped_sample(self) -> int:
        """累计被采样丢弃条数。"""
        return self._seen - self._accepted

    @property
    def rate(self) -> float:
        """当前窗口普通级的采样率；窗口内尚无普通级时为 1。"""
        return self._rate(self._window_actual)

    def stats(self) -> dict[str, int]:
        """返回累计指标，始终满足 ``seen == accepted + dropped_sample``。"""
        return {
            "seen": self._seen,
            "accepted": self._accepted,
            "dropped_sample": self._seen - self._accepted,
        }

    def window_stats(self) -> dict[str, int]:
        """返回当前窗口指标；跨窗口后窗口计数归零。"""
        return {
            "seen": self._window_seen,
            "accepted": self._window_accepted,
            "dropped_sample": self._window_seen - self._window_accepted,
            "actual": self._window_actual,
        }

    def accept(self, record: dict[str, Any]) -> bool:
        """判定一条日志是否放行。保护级恒为 ``True``。"""
        if not isinstance(record, dict):
            raise TypeError("record 必须是 dict")
        now = float(self._clock())
        self._advance_window(now)

        level = record.get("level")
        self._seen += 1
        self._window_seen += 1

        if level in self._protected:
            self._accepted += 1
            self._window_accepted += 1
            return True

        self._window_actual += 1
        allowance = self._window_actual * self._rate(self._window_actual)
        if self._window_normal_accepted < allowance:
            self._window_normal_accepted += 1
            self._accepted += 1
            self._window_accepted += 1
            return True
        return False

    def _rate(self, actual: int) -> float:
        if actual <= 0:
            return 1.0
        return min(1.0, self._budget / actual)

    def _advance_window(self, now: float) -> None:
        if self._window_start is None:
            self._window_start = now
            return
        elapsed = now - self._window_start
        if elapsed < 0.0:
            # 时钟回退按 0 处理，不倒扣窗口起点。
            return
        if elapsed >= self._window:
            self._window_start = now
            self._window_seen = 0
            self._window_accepted = 0
            self._window_actual = 0
            self._window_normal_accepted = 0
