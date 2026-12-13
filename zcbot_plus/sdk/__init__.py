"""插件 SDK：注册、回执、事件身份与受约束的宿主能力。

本包不提供传输、鉴权、采样或落盘实现，那些属于 Provider（Core/Worker）。
"""

from zcbot_plus.sdk.context import Context
from zcbot_plus.sdk.event import Event, RedispatchGuard, RedispatchKey
from zcbot_plus.sdk.manifest import PluginManifest
from zcbot_plus.sdk.receipt import Receipt

__all__ = ["Context", "Event", "PluginManifest", "Receipt", "RedispatchGuard", "RedispatchKey"]
