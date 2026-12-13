"""最小事件分发器：按 kind 串行执行 handler 链并处理回执三态。

Core 只负责事件身份、路由、重分发去重与回灌，不解析 payload 的业务含义。
"""

from __future__ import annotations

import copy
import logging
import uuid
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

from zcbot_plus.ipc.envelope import Envelope
from zcbot_plus.sdk.context import Context, Handler, Sink
from zcbot_plus.sdk.event import Event, RedispatchGuard
from zcbot_plus.sdk.receipt import Receipt

__all__ = ["DispatchOutcome", "EventDispatcher", "event_from_envelope"]

_LOGGER = logging.getLogger(__name__)


def event_from_envelope(
    envelope: Envelope,
    *,
    kind: str | None = None,
    event_id: str | None = None,
    round: int = 0,
) -> Event:
    """把 event 信封还原成 Core 事件；event_id 缺省时生成一次性标识。"""
    if not isinstance(envelope, Envelope):
        raise TypeError("envelope 必须是 Envelope")
    if envelope.t != "event":
        raise ValueError(f"只有 event 信封能构造事件，实际为 {envelope.t!r}")

    resolved_kind = kind or envelope.method
    if not resolved_kind:
        raise ValueError("信封缺少 kind/method，无法按 kind 路由事件")

    resolved_id = event_id
    if resolved_id is None:
        raw_id = envelope.id if envelope.id is not None else envelope.request_id
        resolved_id = str(raw_id) if raw_id is not None else uuid.uuid4().hex

    return Event(event_id=resolved_id, round=round, kind=resolved_kind, payload=envelope.params)


def _copy_payload(payload: Any) -> Any:
    """重分发需要独立快照；不可深拷贝的对象退化为原引用。"""
    try:
        return copy.deepcopy(payload)
    except Exception:
        return payload


@dataclass(frozen=True)
class DispatchOutcome:
    """一次外部注入的处理轨迹：按轮次记录实际执行的每个事件。"""

    events: tuple[Event, ...]
    redispatched: bool

    @property
    def final_event(self) -> Event:
        return self.events[-1]


class EventDispatcher:
    """串行事件链：CONTINUE 前进、SHORT_CIRCUIT 停止、REDISPATCH 回灌。"""

    def __init__(
        self,
        *,
        guard: RedispatchGuard | None = None,
        log_sink: Sink | None = None,
    ) -> None:
        if guard is not None and not isinstance(guard, RedispatchGuard):
            raise TypeError("guard 必须是 RedispatchGuard 或 None")
        self._guard = guard if guard is not None else RedispatchGuard()
        self._log_sink = log_sink
        self._handlers: dict[str, list[tuple[str, Handler]]] = {}

    @property
    def guard(self) -> RedispatchGuard:
        return self._guard

    def register(self, kind: str, plugin_id: str, handler: Handler) -> None:
        """按注册顺序追加一个 handler；同一 kind 的链串行执行。"""
        if not isinstance(kind, str) or not kind:
            raise ValueError("kind 必须是非空 str")
        if not isinstance(plugin_id, str) or not plugin_id:
            raise ValueError("plugin_id 必须是非空 str")
        if not callable(handler):
            raise TypeError("handler 必须可调用")
        self._handlers.setdefault(kind, []).append((plugin_id, handler))

    def register_context(self, ctx: Context, kinds: Iterable[str]) -> None:
        """把一个 Context 在指定 kind 上注册的 handler 接入分发链。"""
        if not isinstance(ctx, Context):
            raise TypeError("ctx 必须是 Context")
        for kind in kinds:
            for handler in ctx.handlers_of(kind):
                self.register(kind, ctx.manifest.name, handler)

    def handlers_of(self, kind: str) -> tuple[tuple[str, Handler], ...]:
        """返回该 kind 的 (plugin_id, handler) 链，供调度与测试观察。"""
        return tuple(self._handlers.get(kind, ()))

    def dispatch(
        self,
        source: Event | Envelope,
        *,
        kind: str | None = None,
        event_id: str | None = None,
        round: int = 0,
    ) -> DispatchOutcome:
        """处理一个事件（或 event 信封），返回实际执行过的轮次轨迹。"""
        if isinstance(source, Envelope):
            event = event_from_envelope(source, kind=kind, event_id=event_id, round=round)
        elif isinstance(source, Event):
            event = source
        else:
            raise TypeError("source 必须是 Event 或 Envelope")

        events = [event]
        while True:
            requested = self._run_round(event)
            if requested is None:
                break
            plugin_id = requested
            if not self._guard.allow(event, plugin_id):
                break
            event = Event(
                event_id=event.event_id,
                round=event.round + 1,
                kind=event.kind,
                payload=_copy_payload(event.payload),
            )
            events.append(event)

        return DispatchOutcome(events=tuple(events), redispatched=len(events) > 1)

    def _run_round(self, event: Event) -> str | None:
        """执行一轮链；返回请求重分发的 plugin_id，None 表示本轮终止。"""
        before = _copy_payload(event.payload)
        for plugin_id, handler in self.handlers_of(event.kind):
            try:
                receipt = Receipt.coerce(handler(event))
            except Exception as exc:
                self._log_handler_error(event, plugin_id, exc)
                return None

            if receipt is Receipt.SHORT_CIRCUIT:
                return None
            if receipt is Receipt.REDISPATCH:
                # 上下文（payload）没有变化时回灌只会原地打转，直接终止。
                if event.payload == before:
                    return None
                return plugin_id
        return None

    def _log_handler_error(self, event: Event, plugin_id: str, exc: Exception) -> None:
        message = f"handler failed, fail-closed: {type(exc).__name__}: {exc}"
        record: dict[str, Any] = {
            "level": "ERROR",
            "message": message,
            "kind": event.kind,
            "event_id": event.event_id,
            "round": event.round,
            "plugin_id": plugin_id,
        }
        if self._log_sink is not None:
            self._log_sink(record)
        else:
            _LOGGER.error(
                "event %s kind=%s round=%s plugin=%s: %s",
                event.event_id,
                event.kind,
                event.round,
                plugin_id,
                message,
            )
