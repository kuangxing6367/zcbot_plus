"""日志有界队列与 spool 兜底：决议第 5 节的第二道闸。

内存队列长度硬上限为 ``capacity``，任何路径都不会越界。队列满时：

- 保护级记录追加写入 append-only JSONL spool 文件，不丢；
- 非保护级记录直接丢弃，并计入 ``dropped_full``；
- spool 写失败计入 ``spool_errors`` 并向日志 sink 报一条 ERROR 摘要，
  绝不静默吞掉，也绝不把记录塞回内存队列。

spool 按写入顺序逐条补发，``drain_spool`` 用消费游标保证同一条不会被
重复 yield；调用方确认后可 ``ack_spool(n)`` 截去已确认前缀或
``clear_spool()`` 清空。只依赖标准库，不碰 socket / 网络 / 数据库。
"""

from __future__ import annotations

import json
import os
import time
from collections import deque
from collections.abc import Callable, Iterable, Iterator
from pathlib import Path
from typing import Any

__all__ = ["BoundedLogQueue"]

DEFAULT_PROTECTED = frozenset({"ERROR", "WARN", "AUDIT"})


def _validate_capacity(capacity: int) -> int:
    if isinstance(capacity, bool) or not isinstance(capacity, int):
        raise TypeError("capacity 必须是整数")
    if capacity < 0:
        raise ValueError("capacity 不能为负数")
    return capacity


def _resolve_protected(protected: Iterable[str] | None) -> frozenset[str]:
    if protected is None:
        return DEFAULT_PROTECTED
    if isinstance(protected, str):
        raise TypeError("protected 必须是级别字符串的可迭代对象，不能是单个字符串")
    levels = frozenset(protected)
    if any(not isinstance(level, str) for level in levels):
        raise TypeError("protected 中的级别必须是字符串")
    return levels


class BoundedLogQueue:
    """有界日志队列 + 保护级 spool 兜底。

    - ``capacity`` 是内存队列的硬上限，含所有入队路径；
    - ``protected`` 默认 ``{"ERROR", "WARN", "AUDIT"}``，与采样器一致；
    - ``spool_path`` 为 spool 文件路径，允许注入；``None`` 表示未配置，
      此时保护级溢出会按写盘失败处理并计入 ``spool_errors``；
    - ``sink`` 可选，用于接收 spool 写失败的 ERROR 摘要。
    """

    def __init__(
        self,
        capacity: int = 4096,
        protected: Iterable[str] | None = None,
        spool_path: str | os.PathLike[str] | None = None,
        *,
        clock: Callable[[], float] = time.monotonic,
        sink: Callable[[dict[str, Any]], None] | None = None,
    ) -> None:
        self._capacity = _validate_capacity(capacity)
        self._protected = _resolve_protected(protected)
        if not callable(clock):
            raise TypeError("clock 必须可调用")
        if sink is not None and not callable(sink):
            raise TypeError("sink 必须可调用")
        self._clock = clock
        self._sink = sink

        self._spool_path = None if spool_path is None else Path(spool_path)
        self._queue: deque[dict[str, Any]] = deque()

        self._spooled = 0
        self._dropped_full = 0
        self._spool_errors = 0

        # spool 以字节游标消费：_drain_pos 之前的内容已 yield 过，
        # _drained 记录已 yield 条数，供 ack 截断后重算游标。
        self._drain_pos = 0
        self._drained = 0
        self._spool_count = self._count_spool_records()

    @property
    def capacity(self) -> int:
        return self._capacity

    @property
    def size(self) -> int:
        """当前内存队列长度，恒 ``<= capacity``。"""
        return len(self._queue)

    @property
    def spooled(self) -> int:
        """累计成功写入 spool 的记录数。"""
        return self._spooled

    @property
    def dropped_full(self) -> int:
        """累计因队列满而丢弃的非保护级记录数。"""
        return self._dropped_full

    @property
    def spool_errors(self) -> int:
        """累计 spool 写盘失败次数。"""
        return self._spool_errors

    @property
    def pending_spool(self) -> int:
        """spool 中尚未确认（未 ack）的记录数。"""
        return self._spool_count

    def stats(self) -> dict[str, int]:
        """返回队列与 spool 的可观测指标。"""
        return {
            "size": len(self._queue),
            "spooled": self._spooled,
            "dropped_full": self._dropped_full,
            "spool_errors": self._spool_errors,
            "pending_spool": self._spool_count,
        }

    def push(self, record: dict[str, Any]) -> bool:
        """入队一条记录；满队列时保护级溢写 spool，非保护级丢弃。"""
        if not isinstance(record, dict):
            raise TypeError("record 必须是 dict")

        if len(self._queue) < self._capacity:
            self._queue.append(record)
            return True

        if record.get("level") in self._protected:
            try:
                self._append_spool(record)
            except (OSError, TypeError, ValueError) as exc:
                self._spool_errors += 1
                self._report_spool_error(record, exc)
                return False
            self._spooled += 1
            self._spool_count += 1
            return True

        self._dropped_full += 1
        return False

    def pop(self) -> dict[str, Any] | None:
        """从内存队列 FIFO 取一条；队列空返回 ``None``。"""
        if not self._queue:
            return None
        return self._queue.popleft()

    def drain_spool(self) -> Iterator[dict[str, Any]]:
        """按写入顺序逐条补发 spool 记录。

        消费游标随 yield 前进，重复调用不会再次产出同一批记录。
        调用方确认后应使用 ``ack_spool(n)`` 或 ``clear_spool()``。
        """
        path = self._spool_path
        if path is None or not path.is_file():
            return

        with path.open("rb") as handle:
            handle.seek(self._drain_pos)
            while True:
                line = handle.readline()
                if not line:
                    break
                self._drain_pos = handle.tell()
                stripped = line.strip()
                if not stripped:
                    continue
                try:
                    record = json.loads(stripped.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    continue
                if not isinstance(record, dict):
                    continue
                self._drained += 1
                yield record

    def ack_spool(self, count: int) -> int:
        """确认并截去 spool 头部 ``count`` 条记录，返回实际移除条数。"""
        if isinstance(count, bool) or not isinstance(count, int):
            raise TypeError("count 必须是整数")
        if count <= 0:
            return 0

        path = self._spool_path
        if path is None or not path.is_file():
            return 0

        with path.open("rb") as handle:
            lines = handle.readlines()
        removed = min(count, len(lines))
        if removed == 0:
            return 0

        remaining = lines[removed:]
        self._drained = min(max(0, self._drained - removed), len(remaining))
        self._rewrite_spool(remaining)
        self._spool_count = sum(1 for line in remaining if line.strip())
        return removed

    def clear_spool(self) -> int:
        """清空 spool，返回清空的记录数。"""
        path = self._spool_path
        removed = self._spool_count
        self._drain_pos = 0
        self._drained = 0
        self._spool_count = 0
        if path is None or not path.is_file():
            return removed

        with path.open("wb"):
            pass
        return removed

    def _append_spool(self, record: dict[str, Any]) -> None:
        if self._spool_path is None:
            raise OSError("未配置 spool_path，无法溢写保护级记录")
        line = json.dumps(record, ensure_ascii=False, separators=(",", ":"))
        with self._spool_path.open("a", encoding="utf-8", newline="\n") as handle:
            handle.write(line + "\n")

    def _count_spool_records(self) -> int:
        path = self._spool_path
        if path is None or not path.is_file():
            return 0
        try:
            with path.open("rb") as handle:
                return sum(1 for line in handle if line.strip())
        except OSError:
            return 0

    def _rewrite_spool(self, lines: list[bytes]) -> None:
        path = self._spool_path
        if path is None:
            return
        temp = path.with_name(path.name + ".tmp")
        with temp.open("wb") as handle:
            handle.writelines(lines)
        temp.replace(path)

        with path.open("rb") as handle:
            for _ in range(self._drained):
                handle.readline()
            self._drain_pos = handle.tell()

    def _report_spool_error(
        self, record: dict[str, Any], exc: Exception
    ) -> None:
        if self._sink is None:
            return
        summary: dict[str, Any] = {
            "level": "ERROR",
            "message": "日志 spool 写盘失败",
            "spool_path": None if self._spool_path is None else str(self._spool_path),
            "record_level": record.get("level"),
            "error": f"{type(exc).__name__}: {exc}",
            "ts": float(self._clock()),
        }
        try:
            self._sink(summary)
        except Exception:
            # sink 自身失败不能反向影响入队路径。
            pass
