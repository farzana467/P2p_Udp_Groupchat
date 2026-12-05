"""Chat ordering test: 4 peers each send 20 chat messages to all others while 10% of packets are
lost. Every peer must receive every other peer's messages exactly once and in order.
Run:  python tests/test_chat_order.py      (takes about 10-20 seconds)
"""
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import protocol as p
from discovery import PeerManager

PEERS, PER_PEER, LOSS = 4, 20, 0.10


def wait_for(cond, timeout=60.0):
    t0 = time.time()
    while time.time() - t0 < timeout:
        if cond():
            return True
        time.sleep(0.1)
    return False


def test_chat_order_no_duplicates():
    received = {i: {} for i in range(1, PEERS + 1)}     # receiver -> sender -> [numbers]

    def make_callback(me):
        def on_message(msg, addr):
            if msg["type"] == p.CHAT:
                received[me].setdefault(msg["sender_id"], []).append(int(msg["payload"]))
        return on_message

    first = PeerManager(0, my_id=1, loss_rate=LOSS, heartbeat_interval=0.3, peer_timeout=5.0,
                        on_message=make_callback(1))
    peers = [first]
    for i in range(2, PEERS + 1):
        peers.append(PeerManager(0, my_id=i, bootstrap=[("127.0.0.1", first.port)],
                                 loss_rate=LOSS, heartbeat_interval=0.3, peer_timeout=5.0,
                                 on_message=make_callback(i)))
        time.sleep(0.2)
    assert wait_for(lambda: all(len(m.peer_ids()) == PEERS - 1 for m in peers)), \
        "peers did not find each other"

    for number in range(PER_PEER):                       # everyone sends 0..19 to everyone
        for m in peers:
            m.broadcast_reliable(p.CHAT, str(number).encode())

    expected = PER_PEER * PEERS * (PEERS - 1)
    wait_for(lambda: sum(len(v) for r in received.values() for v in r.values()) >= expected)
    time.sleep(0.5)                                      # leave time for any duplicate to show up

    assert all(len(s) == PEERS - 1 for s in received.values()), "some senders are missing"
    for receiver, senders in received.items():
        for sender, numbers in senders.items():
            assert numbers == list(range(PER_PEER)), \
                "peer %d got wrong data from peer %d: %s" % (receiver, sender, numbers)
    for m in peers:
        m.close()


if __name__ == "__main__":
    print("running test_chat_order_no_duplicates")
    test_chat_order_no_duplicates()
    print("  OK")
    print("chat order test passed")