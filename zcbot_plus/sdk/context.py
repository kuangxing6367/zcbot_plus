"""插件上下文：SDK 暴露给插件的唯一入口。

只提供声明式注册、回执、只读日志与重分发请求；不暴露宿主框架引用。
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from zcbot_plus.sdk.event import Event
from zcbot_plus.sdk.manifest import PluginManifest
from zcbot_plus.sdk.receipt import Receipt

__all__ = ["Context"]

Handler = Callable[[Event], Receipt | None]
Sink = Callable[[dict[str, Any]], None]

_LOG_LEVELS = ("DEBUG", "INFO", "WARN", "ERROR")


class Context:
    """插件拿到的 ctx。所有宿主级能力由 Worker 以窄接口注入。"""

    def __init__(
        self,
        manifest: PluginManifest,
        *,
        log_sink: Sink | None = None,
    ) -> None:
        if not isinstance(manifest, PluginManifest):
            raise TypeError("manifest 必须是 PluginManifest")
        self._manifest = manifest
        self._log_sink = log_sink
        self._handlers: dict[str, list[Handler]] = {}
        self._commands: dict[str, Callable[..., Any]] = {}

    @property
    def manifest(self) -> PluginManifest:
        return self._manifest

    def on(self, kind: str) -> Callable[[Handler], Handler]:
        """声明一个事件 handler；注册期只登记，不执行。"""

        def register(handler: Handler) -> Handler:
            if not callable(handler):
                raise TypeError("handler 必须可调用")
            self._handlers.setdefault(kind, []).append(handler)
            return handler

        return register

    def command(self, name: str) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """声明一个命令；同名命令在同一 Worker 内拒绝重复注册。"""

        def register(fn: Callable[..., Any]) -> Callable[..., Any]:
            if not callable(fn):
                raise TypeError("command 必须可调用")
            if name in self._commands:
                raise ValueError(f"命令 {name!r} 已注册")
            self._commands[name] = fn
            return fn

        return register

    def handlers_of(self, kind: str) -> tuple[Handler, ...]:
        """返回某事件的已注册 handler，供 Worker 串行/并行调度。"""
        return tuple(self._handlers.get(kind, ()))

    def has_command(self, name: str) -> bool:
        return name in self._commands

    def log(self, level: str, message: str, **fields: Any) -> None:
        """发一条日志摘要。level 由 SDK 约束，采样与落盘在 Provider 侧。"""
        if level not in _LOG_LEVELS:
            raise ValueError(f"level 必须是 {_LOG_LEVELS} 之一，实际为 {level!r}")
        if self._log_sink is None:
            return
        record: dict[str, Any] = {"level": level, "message": message, **fields}
        self._log_sink(record)

    @staticmethod
    def redispatch(event: Event) -> Receipt:
        """请求把当前事件按 round+1 回灌；是否放行由 Core 的 guard 决定。"""
        return Receipt.REDISPATCH
