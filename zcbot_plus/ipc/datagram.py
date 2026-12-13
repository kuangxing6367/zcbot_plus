"""本机回环 UDP 数据报通道：seq 序号 + ACK + 幂等 nonce。

业务帧与 ack 帧同 socket，靠 Envelope 的 msg_type 区分。发送端保留未确认
环形缓冲并重传；接收端按 nonce 幂等消费——重传包直接回缓存 ACK，不重复执行。
"""

from __future__ import annotations

import socket
import threading
import time
from dataclasses import dataclass, field
from typing import Any

from zcbot_plus.ipc.envelope import Envelope

__all__ = ["DatagramChannel", "NonceTable", "ReceiptRecord"]

_ACK = "ack"
_LOOPBACK = "127.0.0.1"


@dataclass(frozen=True)
class ReceiptRecord:
    """一次注入的处理结果，供重传包幂等返回。"""

    result: dict[str, Any] = field(default_factory=dict)


class NonceTable:
    """nonce → 处理结果的有界窗口；占位即视为已收，重复 nonce 不重复执行。"""

    def __init__(self, max_entries: int = 4096) -> None:
        if isinstance(max_entries, bool) or not isinstance(max_entries, int) or max_entries < 1:
            raise ValueError(f"max_entries 必须是正整数，实际为 {max_entries!r}")
        self._max = max_entries
        self._records: dict[str, ReceiptRecord | None] = {}
        self._order: list[str] = []

    def contains(self, nonce: str) -> bool:
        return nonce in self._records

    def get(self, nonce: str) -> ReceiptRecord | None:
        return self._records.get(nonce)

    def reserve(self, nonce: str) -> bool:
        """占位；已存在返回 False。"""
        if nonce in self._records:
            return False
        self._records[nonce] = None
        self._order.append(nonce)
        self._evict()
        return True

    def set(self, nonce: str, record: ReceiptRecord) -> None:
        self._records[nonce] = record
        if nonce not in self._order:
            self._order.append(nonce)
        self._evict()

    def _evict(self) -> None:
        while len(self._order) > self._max:
            self._records.pop(self._order.pop(0), None)


@dataclass
class _Pending:
    frame: Envelope
    last_sent: float
    retries: int = 0


@dataclass
class _Inbound:
    seq: int
    sender: tuple[str, int]


@dataclass
class DatagramChannel:
    """绑定一个 UDP socket 的收发端；receive 返回 (Envelope, nonce, sender)。"""

    sock: socket.socket
    table: NonceTable = field(default_factory=NonceTable)
    retry_interval: float = 0.05
    max_retries: int = 40
    _pending: dict[int, _Pending] = field(default_factory=dict)
    _inbound: dict[str, _Inbound] = field(default_factory=dict)
    _next_seq: int = 0
    _lock: threading.Lock = field(default_factory=threading.Lock)

    @classmethod
    def bind(cls, port: int = 0) -> DatagramChannel:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.bind((_LOOPBACK, port))
        return cls(sock=sock)

    @property
    def address(self) -> tuple[str, int]:
        addr = self.sock.getsockname()
        return (str(addr[0]), int(addr[1]))

    def send(self, envelope: Envelope, nonce: str, target: tuple[str, int]) -> int:
        """登记待确认帧并发出首个包，返回 seq。seq 与 nonce 都写进帧。"""
        with self._lock:
            self._next_seq += 1
            seq = self._next_seq
            frame = Envelope.from_dict({
                **envelope.to_dict(),
                "seq": seq,
                "route_key": nonce,
            })
            self._pending[seq] = _Pending(frame, time.monotonic())
        self._write(frame, target)
        return seq

    def receive(self, timeout: float | None = None) -> tuple[Envelope, str, tuple[str, int]] | None:
        """收一帧业务包：首次占位并上送，重传包回缓存 ACK 不上送。"""
        self.sock.settimeout(timeout)
        try:
            raw, sender = self.sock.recvfrom(65535)
        except socket.timeout:
            return None
        env = Envelope.from_json(raw.decode("utf-8"))
        if env.msg_type == _ACK:
            self._ack(env.seq or 0)
            return None
        nonce = env.route_key or ""
        if not self.table.reserve(nonce):
            inbound = self._inbound.get(nonce)
            if inbound is not None:
                self._send_ack(inbound.seq, nonce, inbound.sender)
            return None
        self._inbound[nonce] = _Inbound(env.seq or 0, (str(sender[0]), int(sender[1])))
        return env, nonce, (str(sender[0]), int(sender[1]))

    def acknowledge(self, nonce: str, record: ReceiptRecord) -> None:
        """业务处理完成：登记结果并回 ACK 给原发送端。"""
        self.table.set(nonce, record)
        inbound = self._inbound.get(nonce)
        if inbound is not None:
            self._send_ack(inbound.seq, nonce, inbound.sender)
            self._inbound.pop(nonce, None)

    def flush(self, target: tuple[str, int]) -> int:
        """重发所有超时未确认帧，返回本次重发数量。"""
        now = time.monotonic()
        resent = 0
        with self._lock:
            expired = [
                item
                for item in self._pending.items()
                if now - item[1].last_sent >= self.retry_interval
            ]
            for seq, pending in expired:
                if pending.retries >= self.max_retries:
                    self._pending.pop(seq, None)
                    continue
                pending.retries += 1
                pending.last_sent = now
                self._write(pending.frame, target)
                resent += 1
        return resent

    def pending_count(self) -> int:
        with self._lock:
            return len(self._pending)

    def _ack(self, seq: int) -> None:
        with self._lock:
            self._pending.pop(seq, None)

    def _send_ack(self, seq: int, nonce: str, target: tuple[str, int]) -> None:
        ack = Envelope(t="pong", seq=seq, route_key=nonce, msg_type=_ACK)
        self.sock.sendto(ack.to_json().encode("utf-8"), target)

    def _write(self, frame: Envelope, target: tuple[str, int]) -> None:
        self.sock.sendto(frame.to_json().encode("utf-8"), target)
