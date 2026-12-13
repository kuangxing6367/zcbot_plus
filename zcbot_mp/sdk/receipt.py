"""插件 handler 的回执三态：事件链下一步的统一契约。"""

from __future__ import annotations

from enum import Enum

__all__ = ["Receipt"]


class Receipt(str, Enum):
    """串行链每一步必须返回的状态。"""

    CONTINUE = "continue"
    SHORT_CIRCUIT = "short_circuit"
    REDISPATCH = "redispatch"

    @classmethod
    def coerce(cls, value: Receipt | str | bool | None) -> Receipt:
        """归一 handler 返回值；None/True 视为继续，False 视为短路。"""
        if isinstance(value, cls):
            return value
        if value is None or value is True:
            return cls.CONTINUE
        if value is False:
            return cls.SHORT_CIRCUIT
        if isinstance(value, str):
            try:
                return cls(value)
            except ValueError as exc:
                raise ValueError(f"未知回执：{value!r}") from exc
        raise TypeError(f"回执必须是 Receipt/str/bool/None，实际为 {type(value).__name__}")
