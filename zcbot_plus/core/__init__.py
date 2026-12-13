"""Core 运行时：事件身份、路由与分发。

当前只提供最小事件分发器，不持有 DB、协议或 Web 资源。
"""

from zcbot_plus.core.dispatcher import (
    DispatchOutcome,
    EventDispatcher,
    event_from_envelope,
)

__all__ = ["DispatchOutcome", "EventDispatcher", "event_from_envelope"]
