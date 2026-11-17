"""Tests for the reliability layer. Run:  python tests/test_reliability.py"""
import os
import sys
import threading
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import protocol as p
from reliability import ReliableChannel


def test_loss_order_no_duplicates():
    """200 messages, 20% loss in BOTH directions -> all arrive once, in order."""
    got = []
    a = ReliableChannel(1, 0, lambda m, ad: None, loss_rate=0.2)
    b = ReliableChannel(2, 0, lambda m, ad: got.append(int(m["payload"])), loss_rate=0.2)
    dest = ("127.0.0.1", b.port)
    for i in range(200):
        a.send_reliable(dest, p.CHAT, str(i).encode())
    assert a.wait_all_acked(60), "not all packets acknowledged"
    time.sleep(0.3)
    assert got == list(range(200)), "wrong order / missing / duplicates"
    print("  retransmits:", a.stats["retransmits"], "duplicates seen:", b.stats["duplicates"])
    a.close(); b.close()


def test_four_peers_all_to_all():
    """4 peers each send 50 msgs to the 3 others, 15% loss. Per-sender order kept."""
    n, per = 4, 50
    logs = {i: {j: [] for j in range(n) if j != i} for i in range(n)}
    lock = threading.Lock()
    chans = []
    for i in range(n):
        def cb(m, ad, me=i):
            with lock:
                logs[me][m["sender_id"] - 1].append(int(m["payload"]))
        chans.append(ReliableChannel(i + 1, 0, cb, loss_rate=0.15))
    for i, c in enumerate(chans):
        for k in range(per):
            for j, d in enumerate(chans):
                if i != j:
                    c.send_reliable(("127.0.0.1", d.port), p.CHAT, str(k).encode())
    for c in chans:
        assert c.wait_all_acked(60)
    time.sleep(0.3)
    for me in range(n):
        for src in logs[me]:
            assert logs[me][src] == list(range(per)), (me, src)
    for c in chans:
        c.close()


def test_failure_detection():
    """Sending to a dead peer triggers on_peer_failed after retries run out."""
    failed = []
    a = ReliableChannel(1, 0, lambda m, ad: None, on_peer_failed=failed.append,
                        max_retries=3, silence_timeout=3.0)
    dead = ("127.0.0.1", 59999)   # nobody listens here
    a.send_reliable(dead, p.CHAT, b"anyone?")
    t0 = time.time()
    while not failed and time.time() - t0 < 15:
        time.sleep(0.1)
    assert failed == [dead], "failure was not detected"
    print("  detected in %.1fs" % (time.time() - t0))
    a.close()


def test_heavy_loss_no_false_failure():
    """1500 packets at 10% loss each way: peer must NOT be declared failed."""
    got, fails = [], []
    a = ReliableChannel(1, 0, lambda m, ad: None, on_peer_failed=fails.append,
                        loss_rate=0.1, window=64)
    b = ReliableChannel(2, 0, lambda m, ad: got.append(1), loss_rate=0.1)
    dest = ("127.0.0.1", b.port)
    for _ in range(1500):
        a.send_reliable(dest, p.CHUNK_DATA, b"x" * 1000)
    assert a.wait_all_acked(120)
    time.sleep(0.5)
    assert not fails and len(got) == 1500, (len(got), fails)
    a.close(); b.close()


def test_unreliable_passthrough():
    got = []
    a = ReliableChannel(1, 0, lambda m, ad: None)
    b = ReliableChannel(2, 0, lambda m, ad: got.append(m["type"]))
    a.send_unreliable(("127.0.0.1", b.port), p.HEARTBEAT)
    time.sleep(0.3)
    assert got == [p.HEARTBEAT]
    a.close(); b.close()


if __name__ == "__main__":
    for t in (test_unreliable_passthrough, test_loss_order_no_duplicates,
              test_heavy_loss_no_false_failure,
              test_four_peers_all_to_all, test_failure_detection):
        print("running", t.__name__)
        t()
        print("  OK")
    print("all reliability tests passed")
