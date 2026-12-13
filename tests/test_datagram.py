"""UDP 数据报通道验收：真 socket 回环、ACK 清零、重传幂等。"""

from zcbot_plus.ipc.datagram import DatagramChannel, NonceTable, ReceiptRecord
from zcbot_plus.ipc.envelope import Envelope


def test_nonce_table_reserve_and_set():
    table = NonceTable(max_entries=2)
    assert table.reserve("n1") is True
    assert table.reserve("n1") is False
    assert table.contains("n1") is True
    table.set("n1", ReceiptRecord(result={"ok": 1}))
    assert table.get("n1") == ReceiptRecord(result={"ok": 1})

    table.reserve("n2")
    table.reserve("n3")
    assert table.contains("n1") is False
    assert table.contains("n3") is True


def test_channel_send_receive_ack():
    sender = DatagramChannel.bind()
    receiver = DatagramChannel.bind()
    try:
        env = Envelope(t="event", method="message", params={"text": "hi"})
        seq = sender.send(env, "nonce-1", receiver.address)
        assert seq == 1
        assert sender.pending_count() == 1

        got = receiver.receive(timeout=0.5)
        assert got is not None
        recv_env, nonce, sender_addr = got
        assert recv_env.method == "message"
        assert recv_env.params == {"text": "hi"}
        assert recv_env.seq == 1
        assert nonce == "nonce-1"

        receiver.acknowledge(nonce, ReceiptRecord(result={"ok": True}))
        assert sender.receive(timeout=0.5) is None
        assert sender.pending_count() == 0
    finally:
        sender.sock.close()
        receiver.sock.close()


def test_retransmit_is_idempotent():
    sender = DatagramChannel.bind()
    receiver = DatagramChannel.bind()
    try:
        env = Envelope(t="event", method="message", params={"n": 1})
        sender.send(env, "nonce-dup", receiver.address)

        first = receiver.receive(timeout=0.5)
        assert first is not None
        recv_env, nonce, _ = first
        receiver.acknowledge(nonce, ReceiptRecord(result={"runs": 1}))

        duplicate = Envelope.from_dict({**env.to_dict(), "seq": 1, "route_key": "nonce-dup"})
        receiver.sock.sendto(duplicate.to_json().encode("utf-8"), receiver.address)

        second = receiver.receive(timeout=0.5)
        assert second is None
        assert receiver.table.get("nonce-dup") == ReceiptRecord(result={"runs": 1})
    finally:
        sender.sock.close()
        receiver.sock.close()


def test_flush_resends_pending():
    sender = DatagramChannel.bind()
    receiver = DatagramChannel.bind()
    try:
        sender.retry_interval = 0.0
        sender.send(Envelope(t="event", method="m"), "nonce-flush", receiver.address)
        assert sender.flush(receiver.address) == 1
        got = receiver.receive(timeout=0.5)
        assert got is not None
        assert got[1] == "nonce-flush"
    finally:
        sender.sock.close()
        receiver.sock.close()


def test_bad_seq_and_nonce_rejected():
    import pytest

    with pytest.raises(ValueError):
        Envelope(t="req", seq=-1)
    with pytest.raises(ValueError):
        NonceTable(max_entries=0)
