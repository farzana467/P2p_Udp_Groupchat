"""Run demo_files with diagnostics: why does a peer get removed?

Run from the project root instead of demo_files.py, with the same arguments:
    python tools/diagnose_peer.py 5001 --name Ali --loss 0.05
Whenever a peer is removed it prints [DBG] with the reason and how long ago the last packet and the
last heartbeat of that peer were seen. (rx_queue is only available on Linux, it shows -1KB on Windows.)
"""
import os, sys, time, threading
sys.path.insert(0, "src")
import protocol as p, discovery, demo_files

last_any, last_hb = {}, {}
_unpack = p.unpack
def unpack(d):
    m = _unpack(d)
    if m:
        t = time.time()
        last_any[m["sender_id"]] = t
        if m["type"] == p.HEARTBEAT:
            last_hb[m["sender_id"]] = t
    return m
p.unpack = unpack

PORT = int(sys.argv[1])
def rxq():
    try:
        for line in open("/proc/net/udp").read().splitlines()[1:]:
            f = line.split()
            if int(f[1].split(":")[1], 16) == PORT:
                return int(f[4].split(":")[1], 16)
    except Exception:
        pass
    return -1

orig = discovery.PeerManager._remove
def _remove(self, sid, reason):
    now = time.time()
    print("[DBG] remove %s reason=%s since_any_packet=%.1fs since_heartbeat=%.1fs rx_queue=%dKB"
          % (sid, reason, now - last_any.get(sid, 0), now - last_hb.get(sid, 0), rxq() // 1024), flush=True)
    return orig(self, sid, reason)
discovery.PeerManager._remove = _remove

def sampler():
    peak = 0
    while True:
        time.sleep(0.25)
        peak = max(peak, rxq())
        if int(time.time()) % 10 == 0 and peak > 0:
            print("[DBG] peak rx_queue so far %d KB" % (peak // 1024), flush=True)
            time.sleep(1)
threading.Thread(target=sampler, daemon=True).start()
sys.argv = ["demo_files.py"] + sys.argv[1:]
demo_files.main()
