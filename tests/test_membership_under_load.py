"""Membership and takeover under packet loss and load.  Run:  python tests/test_membership_under_load.py

1. ACK-only liveness: a peer that is busy receiving our reliable data (and only answers with ACKs)
   must not be declared dead just because its heartbeats are late or missing. (5 peers, 5% loss)
2. A peer that was declared failed during a blackout must be usable again afterwards.
3. Peer names are known from the moment a peer is registered.
4. A joining peer takes over a fair share of chunks within a reasonable time (5 peers, 5% loss).
"""
import os
import shutil
import sys
import tempfile
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import protocol as p
from discovery import PeerManager
from filestore import FileNode

LOSS = 0.05
FAST = dict(heartbeat_interval=0.3, peer_timeout=2.0)


def wait_for(cond, timeout=30.0, step=0.1):
    t0 = time.time()
    while time.time() - t0 < timeout:
        if cond():
            return True
        time.sleep(step)
    return False


def test_ack_only_peers_stay_alive_5_peers_5pct_loss():
    left_events = []                         # (observer, peer, reason)
    heartbeats_on = [True]
    got = {i: [] for i in range(2, 6)}

    def make(i, **kw):
        def on_left(pid, reason, me=i):
            left_events.append((me, pid, reason))

        def on_msg(msg, addr, me=i):
            if msg["type"] == p.CHAT and me in got:
                got[me].append(int(msg["payload"]))
        m = PeerManager(0, my_id=i, loss_rate=LOSS, on_peer_left=on_left, on_message=on_msg, **FAST, **kw)
        orig = m.channel.send_unreliable

        def maybe_drop(addr, t, payload=b"", orig=orig):
            if t == p.HEARTBEAT and not heartbeats_on[0]:
                return                       # simulate heartbeats delayed behind a data backlog
            return orig(addr, t, payload)
        m.channel.send_unreliable = maybe_drop
        return m

    first = make(1)
    peers = [first] + [make(i, bootstrap=[("127.0.0.1", first.port)]) for i in range(2, 6)]
    assert wait_for(lambda: all(len(m.peer_ids()) == 4 for m in peers), 40), "group did not form"
    left_events.clear()

    heartbeats_on[0] = False                 # 6 seconds without any heartbeat (timeout is 2 s)
    n = 0
    t0 = time.time()
    while time.time() - t0 < 6.0:
        first.broadcast_reliable(p.CHAT, str(n).encode())    # peers 2..5 answer with ACKs only
        n += 1
        time.sleep(0.1)
    wrongly_removed = [e for e in left_events if e[0] == 1]
    assert first.peer_ids() == [2, 3, 4, 5] and not wrongly_removed, \
        "peer 1 removed peers it was actively exchanging data with: %s" % wrongly_removed
    heartbeats_on[0] = True
    assert wait_for(lambda: all(len(m.peer_ids()) == 4 for m in peers), 40), "membership did not recover"
    assert wait_for(lambda: all(got[i] == list(range(n)) for i in got), 40), "chat not complete/in order"
    for m in peers:
        m.close()


def test_peer_usable_again_after_blackout():
    got = []
    a = PeerManager(0, my_id=1, loss_rate=LOSS, **FAST)
    b = PeerManager(0, my_id=2, bootstrap=[("127.0.0.1", a.port)], loss_rate=LOSS,
                    on_message=lambda m, ad: got.append(m["payload"]) if m["type"] == p.CHAT else None, **FAST)
    assert wait_for(lambda: a.peer_ids() == [2] and b.peer_ids() == [1], 20)
    for m in (a, b):                         # make the reliability layer give up quickly
        m.channel.max_retries = 3
        m.channel.silence_timeout = 3.0
    blackout = [True]
    for m in (a, b):
        raw = m.channel._raw_send
        m.channel._raw_send = lambda pkt, addr, raw=raw: None if blackout[0] else raw(pkt, addr)
    a.broadcast_reliable(p.CHAT, b"before")  # stays unacknowledged during the blackout
    time.sleep(7.0)                          # longer than silence_timeout: the layer gives up
    blackout[0] = False
    assert wait_for(lambda: a.peer_ids() == [2] and b.peer_ids() == [1], 30), "peers did not find each other again"
    a.broadcast_reliable(p.CHAT, b"after")
    assert wait_for(lambda: got == [b"before", b"after"], 30), "got %r" % got
    a.close(); b.close()


def test_names_known_from_registration():
    a = PeerManager(0, my_id=1, name="Ali", **FAST)
    b = PeerManager(0, my_id=2, name="Sara", bootstrap=[("127.0.0.1", a.port)], **FAST)
    assert wait_for(lambda: a.peer_ids() == [2] and b.peer_ids() == [1], 20)
    assert a.peer_name(2) == "Sara" and b.peer_name(1) == "Ali"
    b.close()
    assert wait_for(lambda: a.peer_ids() == [], 10)
    assert a.peer_name(2) == "Sara", "the name of a peer that left must still be known"
    a.close()


def test_new_peer_takes_over_share_5_peers_5pct_loss():
    tmp = tempfile.mkdtemp(prefix="p2p_takeover_")
    cfg = dict(heartbeat_interval=0.5, peer_timeout=5.0, rebalance_grace=1.5, loop_interval=0.5, loss_rate=LOSS)
    try:
        path = os.path.join(tmp, "f.bin")
        import random
        open(path, "wb").write(random.Random(3).randbytes(4 * 1024 * 1024))     # 256 chunks
        first = FileNode(0, os.path.join(tmp, "n1"), my_id=1, **cfg)
        nodes = [first] + [FileNode(0, os.path.join(tmp, "n%d" % i), my_id=i,
                                    bootstrap=[("127.0.0.1", first.port)], **cfg) for i in (2, 3, 4)]
        assert wait_for(lambda: all(len(x.pm.peer_ids()) == 3 for x in nodes), 40)
        fid = first.publish(path)
        n = first.manifests[fid]["n"]
        assert wait_for(lambda: all(sum(1 for x in nodes if i in x.local.get(fid, ())) >= 2 for i in range(n)), 90)
        newcomer = FileNode(0, os.path.join(tmp, "n5"), my_id=5, bootstrap=[("127.0.0.1", first.port)], **cfg)
        t0 = time.time()
        want = int(0.30 * n)                 # fair share with 5 peers and 2 replicas is 40%
        ok = wait_for(lambda: len(newcomer.local.get(fid, ())) >= want, 90, 0.2)
        took = time.time() - t0
        print("  newcomer holds %d of %d chunks after %.0f s" % (len(newcomer.local.get(fid, ())), n, took))
        assert ok, "newcomer took over only %d of %d chunks in 90 s" % (len(newcomer.local.get(fid, ())), n)
        for x in nodes + [newcomer]:
            x.close()
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    for t in (test_ack_only_peers_stay_alive_5_peers_5pct_loss, test_peer_usable_again_after_blackout,
              test_names_known_from_registration, test_new_peer_takes_over_share_5_peers_5pct_loss):
        print("running", t.__name__)
        try:
            t()
            print("  OK")
        except Exception as e:
            print("  FAILED:", repr(e)[:300])
    print("done")
