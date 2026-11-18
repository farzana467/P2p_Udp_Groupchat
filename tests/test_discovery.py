"""Tests for peer discovery / membership. Run:  python tests/test_discovery.py"""
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import protocol as p
from discovery import PeerManager

FAST = dict(heartbeat_interval=0.3, peer_timeout=2.0)


def wait_for(cond, timeout=15.0):
    t0 = time.time()
    while time.time() - t0 < timeout:
        if cond():
            return True
        time.sleep(0.1)
    return False


def make_group(n=4, loss=0.0):
    first = PeerManager(0, my_id=1, loss_rate=loss, **FAST)
    boot = [("127.0.0.1", first.port)]
    group = [first]
    for i in range(2, n + 1):
        group.append(PeerManager(0, my_id=i, bootstrap=boot, loss_rate=loss, **FAST))
        time.sleep(0.2)
    return group


def test_four_peers_discover_each_other():
    g = make_group(4)
    ok = wait_for(lambda: all(len(m.peer_ids()) == 3 for m in g))
    assert ok, [m.peer_ids() for m in g]
    for m in g:
        m.close()


def test_discovery_with_packet_loss():
    g = make_group(4, loss=0.1)
    ok = wait_for(lambda: all(len(m.peer_ids()) == 3 for m in g), 30)
    assert ok, [m.peer_ids() for m in g]
    for m in g:
        m.close()


def test_crash_detected_and_graceful_leave():
    g = make_group(4)
    assert wait_for(lambda: all(len(m.peer_ids()) == 3 for m in g))
    t0 = time.time()
    g[3].close()                                   # crash: no LEAVE sent
    assert wait_for(lambda: all(4 not in m.peer_ids() for m in g[:3]), 10)
    print("  crash detected in %.1fs" % (time.time() - t0))
    t0 = time.time()
    g[2].leave()                                   # graceful
    assert wait_for(lambda: all(3 not in m.peer_ids() for m in g[:2]), 5)
    print("  graceful leave noticed in %.1fs" % (time.time() - t0))
    for m in g[:2]:
        m.close()


def test_restart_rejoin_and_reliable_chat():
    got = {1: [], 4: []}
    g = make_group(4)
    g[0].on_message = lambda m, a: got[1].append(m["payload"].decode())
    assert wait_for(lambda: all(len(m.peer_ids()) == 3 for m in g))
    g[0].broadcast_reliable(p.CHAT, b"before-crash")     # build up sequence numbers
    time.sleep(0.5)
    g[3].close()
    assert wait_for(lambda: 4 not in g[0].peer_ids(), 10)
    # peer 4 restarts: same id, new process/session, new port
    boot = [("127.0.0.1", g[0].port)]
    new4 = PeerManager(0, my_id=4, bootstrap=boot,
                       on_message=lambda m, a: got[4].append(m["payload"].decode()), **FAST)
    assert wait_for(lambda: 4 in g[0].peer_ids() and len(new4.peer_ids()) == 3)
    new4.broadcast_reliable(p.CHAT, b"hello-from-4")
    g[0].broadcast_reliable(p.CHAT, b"hello-from-1")
    assert wait_for(lambda: "hello-from-4" in got[1] and "hello-from-1" in got[4])
    for m in g[:3] + [new4]:
        m.close()


if __name__ == "__main__":
    for t in (test_four_peers_discover_each_other, test_discovery_with_packet_loss,
              test_crash_detected_and_graceful_leave, test_restart_rejoin_and_reliable_chat):
        print("running", t.__name__)
        t()
        print("  OK")
    print("all discovery tests passed")
