"""插件清单：注册期声明能力，Worker 据此建路由。

清单在加载期构造，纯数据、无副作用；Core 与 Worker 握手时校验。
"""

from __future__ import annotations

from dataclasses import dataclass, field

__all__ = ["PluginManifest"]


@dataclass(frozen=True)
class PluginManifest:
    """插件声明。hooks/commands 名在同一 Worker 内必须唯一。"""

    name: str
    api_version: str
    hooks: tuple[str, ...] = field(default_factory=tuple)
    commands: tuple[str, ...] = field(default_factory=tuple)
    write_intents: tuple[str, ...] = field(default_factory=tuple)
    isolation_group: str = "default"
    untrusted: bool = False

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not self.name:
            raise ValueError("name 必须是非空 str")
        if not isinstance(self.api_version, str) or not self.api_version:
            raise ValueError("api_version 必须是非空 str")
        if isinstance(self.untrusted, bool) is False:
            raise ValueError("untrusted 必须是 bool")
        for label, values in (
            ("hooks", self.hooks),
            ("commands", self.commands),
            ("write_intents", self.write_intents),
        ):
            if not isinstance(values, tuple):
                raise ValueError(f"{label} 必须是 tuple")
            if len(set(values)) != len(values):
                raise ValueError(f"{label} 含重复项：{values!r}")
            if any(not isinstance(item, str) or not item for item in values):
                raise ValueError(f"{label} 必须全为非空 str")

    def to_dict(self) -> dict[str, object]:
        return {
            "name": self.name,
            "api_version": self.api_version,
            "hooks": list(self.hooks),
            "commands": list(self.commands),
            "write_intents": list(self.write_intents),
            "isolation_group": self.isolation_group,
            "untrusted": self.untrusted,
        }
