"""Run all measurements for the report. Writes CSV files into ./results/

  python tests/measure_all.py              full run (about 5-8 minutes)
  python tests/measure_all.py --quick      short run (about 2 minutes) to check it works
  python tests/measure_all.py --only e2,e3 run only some experiments

Experiments
  e1  reliability layer: throughput / retransmissions vs packet loss
  e2  multi-source download: download time vs number of source peers (and loss)
  e3  fault tolerance: download with and without a source crash, crash detection time,
      time to restore 2 copies of every chunk (re-replication)
  e4  replication factor trade-off: storage, publish cost, availability after peer failures
  e5  group chat: delivery time, ordering and retransmissions vs packet loss
Then run:  python tests/make_graphs.py
Close other heavy programs while measuring; results depend on your machine.
"""
import argparse
import csv
import hashlib
import itertools
import os
import random
import shutil
import statistics
import sys
import tempfile
import threading
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import protocol as p
from discovery import PeerManager
from filestore import FileNode
from reliability import ReliableChannel

OUT = "results"
TMP = tempfile.mkdtemp(prefix="p2p_measure_")
FAST = dict(heartbeat_interval=0.3, peer_timeout=2.0, rebalance_grace=1.5, loop_interval=0.5)
FILE_SIZE = 2 * 1024 * 1024


def save(name, rows):
    os.makedirs(OUT, exist_ok=True)
    path = os.path.join(OUT, name)
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)
    print("   saved", path)


def wait_for(cond, timeout=60.0, step=0.1):
    t0 = time.time()
    while time.time() - t0 < timeout:
        if cond():
            return True
        time.sleep(step)
    return False


def make_file(name, size, seed):
    path = os.path.join(TMP, name)
    with open(path, "wb") as f:
        f.write(random.Random(seed).randbytes(size))
    return path


def sha_file(path):
    with open(path, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


def copies(nodes, fid, n):
    return [sum(1 for x in nodes if i in x.local.get(fid, ())) for i in range(n)]


def make_group(n, loss=0.0, replicas=2, tag="n"):
    """n normal peers with ids 1..n, all joined through peer 1."""
    base = os.path.join(TMP, "%s_%d" % (tag, random.getrandbits(24)))
    first = FileNode(0, base + "_1", my_id=1, loss_rate=loss, replicas=replicas, **FAST)
    nodes, boot = [first], [("127.0.0.1", first.port)]
    for i in range(2, n + 1):
        nodes.append(FileNode(0, "%s_%d" % (base, i), my_id=i, bootstrap=boot,
                              loss_rate=loss, replicas=replicas, **FAST))
        time.sleep(0.15)
    assert wait_for(lambda: all(len(x.pm.peer_ids()) == n - 1 for x in nodes), 60), \
        "group did not form"
    return nodes


def become_pure_client(node, others, fid):
    """Empty this peer's chunk store and stop it taking chunks, so that a download measures
    fetching EVERYTHING from other peers (the number of other peers = number of sources)."""
    node.rebalance_grace = 1e9
    wait_for(lambda: not node._fetching and node._fetch_q.empty(), 60)   # finish pending fetches
    for idx in list(node.local.get(fid, ())):
        try:
            os.remove(node._chunk_path(fid, idx))
        except OSError:
            pass
    with node.lock:
        node.local[fid].clear()
        node._inv_dirty = True
    assert wait_for(lambda: all(not x.remote_inv.get(node.my_id, {}).get(fid) for x in others), 60)


def throttle_uploads(node, kbps):
    """Emulate a limited upload link: this peer serves at most 'kbps' KB/s of chunk data."""
    orig, gate = node._serve, threading.Lock()

    def slow(addr, fid, idx, rid):
        with gate:
            time.sleep(16384 / (kbps * 1024.0))
        orig(addr, fid, idx, rid)
    node._serve = slow


def stop_being_client(node):
    node.rebalance_grace = FAST["rebalance_grace"]


def publish_and_settle(nodes, path, replicas=2):
    t0 = time.time()
    fid = nodes[0].publish(path)
    pub_secs = time.time() - t0
    n = nodes[0].manifests[fid]["n"]
    need = min(replicas, len(nodes))
    assert wait_for(lambda: min(copies(nodes, fid, n)) >= need, 90), "replication did not finish"
    return fid, n, pub_secs


def close_all(*groups):
    for g in groups:
        for x in g:
            if x is not None:
                try:
                    x.close()
                except Exception:
                    pass


# ---------------------------------------------------------------- e1
def e1(quick):
    print("[e1] reliability layer vs packet loss")
    rows = []
    packets, size = (200, 1000) if quick else (400, 1000)
    for loss in ([0, 0.1] if quick else [0, 0.05, 0.1, 0.2]):
        got = []
        a = ReliableChannel(1, 0, lambda m, ad: None, loss_rate=loss, window=64)
        b = ReliableChannel(2, 0, lambda m, ad: got.append(m["seq"]), loss_rate=loss)
        dest, payload = ("127.0.0.1", b.port), b"x" * size
        t0 = time.time()
        for _ in range(packets):
            a.send_reliable(dest, p.CHUNK_DATA, payload)
        ok = a.wait_all_acked(300)
        secs = time.time() - t0
        time.sleep(0.5)
        row = {"loss_percent": int(loss * 100), "packets": packets, "seconds": round(secs, 3),
               "throughput_KBps": round(packets * size / 1024 / max(secs, 1e-6), 1),
               "retransmissions": a.stats["retransmits"],
               "all_delivered_in_order": bool(ok and got == list(range(1, packets + 1)))}
        print("  ", row)
        rows.append(row)
        a.close(); b.close()
    save("e1_reliability_vs_loss.csv", rows)


# ---------------------------------------------------------------- e2
# (packet loss, per-peer upload limit in KB/s; 0 = unlimited)
E2_CONFIGS = [(0.0, 0), (0.05, 0), (0.0, 1000)]


def e2(quick, only_cfg=None):
    print("[e2] download time vs number of source peers")
    rows = []
    path = make_file("e2.bin", FILE_SIZE, 11)
    digest = sha_file(path)
    ks = [1, 2] if quick else [1, 2, 3, 4, 5]            # number of source peers
    cfgs = E2_CONFIGS[:1] if quick else E2_CONFIGS
    if only_cfg is not None:
        cfgs = [E2_CONFIGS[only_cfg]]
    for loss, limit in cfgs:
        reps = 2 if (quick or loss > 0) else 3
        for k in ks:
            nodes = make_group(k + 1, loss=loss)          # k sources + the downloading peer
            fid, n, _ = publish_and_settle(nodes, path)
            dl, sources = nodes[-1], nodes[:-1]
            become_pure_client(dl, sources, fid)
            assert wait_for(lambda: len(dl.chunk_holders(fid)) == n, 30), "downloader lacks map"
            if limit:
                for x in sources:
                    throttle_uploads(x, limit)
            for r in range(reps):
                dest = os.path.join(TMP, "dl_e2.bin")
                st = dl.download("e2.bin", dest, workers=8)
                assert sha_file(dest) == digest
                per_src = [v for kk, v in st["chunks_by_source"].items() if kk != "local"]
                row = {"loss_percent": int(loss * 100), "upload_limit_KBps": limit,
                       "source_peers": k, "run": r + 1,
                       "seconds": st["seconds"], "throughput_KBps": st["throughput_KBps"],
                       "sources_used": len(per_src),
                       "max_share_from_one_source_percent": round(100.0 * max(per_src) / sum(per_src), 1),
                       "retries": st["retries"]}
                print("  ", row)
                rows.append(row)
            close_all(nodes)
    save("e2_download_vs_sources.csv" if only_cfg is None else "e2_part%d.csv" % only_cfg, rows)


# ---------------------------------------------------------------- e3
def e3(quick):
    print("[e3] fault tolerance: crash during download")
    rows = []
    path = make_file("e3.bin", 2 * FILE_SIZE, 12)          # 4 MB so the download lasts a while
    digest = sha_file(path)
    for trial in range(1 if quick else 3):
        nodes = make_group(5)                                # peers 1-4 + downloader (5)
        fid, n, _ = publish_and_settle(nodes, path)
        dl = nodes[4]                                        # a normal peer keeps its own share
        assert wait_for(lambda: len(dl.chunk_holders(fid)) == n, 30)
        dest = os.path.join(TMP, "dl_e3.bin")
        base = dl.download("e3.bin", dest, request_timeout=2.0)              # no crash
        assert sha_file(dest) == digest
        crash_time = []

        def progress(done, total):
            if done >= total // 4 and not crash_time:
                crash_time.append(time.time())
                nodes[1].close()                                              # crash source 2

        st = dl.download("e3.bin", dest, request_timeout=2.0, progress=progress)
        assert sha_file(dest) == digest, "file corrupted after crash"
        t_crash = crash_time[0]
        alive = [nodes[0], nodes[2], nodes[3], nodes[4]]
        detected = wait_for(lambda: all(2 not in x.pm.peer_ids() for x in alive), 30, 0.05)
        t_detect = time.time() - t_crash if detected else float("nan")
        restored = wait_for(lambda: min(copies(alive, fid, n)) >= 2, 120, 0.2)
        t_restore = time.time() - t_crash if restored else float("nan")
        row = {"trial": trial + 1, "baseline_seconds": base["seconds"],
               "with_crash_seconds": st["seconds"],
               "extra_seconds_due_to_crash": round(st["seconds"] - base["seconds"], 2),
               "retries": st["retries"], "file_ok": True,
               "crash_detected_after_s": round(t_detect, 2),
               "two_copies_restored_after_s": round(t_restore, 2)}
        print("  ", row)
        rows.append(row)
        close_all(nodes)
    save("e3_fault_tolerance.csv", rows)


# ---------------------------------------------------------------- e4
def e4(quick):
    print("[e4] replication factor trade-off")
    rows = []
    path = make_file("e4.bin", FILE_SIZE, 13)
    for r in ([1, 2] if quick else [1, 2, 3]):
        nodes = make_group(4, replicas=r)
        fid, n, pub = publish_and_settle(nodes, path, replicas=r)
        held = {x.my_id: set(x.local.get(fid, ())) for x in nodes}
        total = sum(len(v) for v in held.values())
        ids = list(held)

        def avail(lost):
            ok = sum(1 for c in range(n) if any(c in held[i] for i in ids if i not in lost))
            return 100.0 * ok / n
        worst1 = min(avail({i}) for i in ids)
        worst2 = min(avail(set(c)) for c in itertools.combinations(ids, 2))
        row = {"replicas": r, "chunks": n, "storage_overhead_x": round(total / n, 2),
               "max_share_of_file_on_one_peer_percent": round(100.0 * max(len(v) for v in held.values()) / n, 1),
               "publish_seconds": round(pub, 2),
               "worst_availability_lose_1_peer_percent": round(worst1, 1),
               "worst_availability_lose_2_peers_percent": round(worst2, 1)}
        print("  ", row)
        rows.append(row)
        close_all(nodes)
    save("e4_replication_tradeoff.csv", rows)


# ---------------------------------------------------------------- e5
def e5(quick):
    print("[e5] group chat vs packet loss")
    rows = []
    per = 30 if quick else 50
    for loss in ([0, 0.1] if quick else [0, 0.1, 0.2]):
        got = {i: {} for i in range(1, 5)}
        dup = [0]
        mgrs = []

        def make_cb(me):
            def cb(m, addr):
                if m["type"] == p.CHAT:
                    got[me].setdefault(m["sender_id"], []).append(int(m["payload"]))
            return cb
        first = PeerManager(0, my_id=1, loss_rate=loss, heartbeat_interval=0.3,
                            peer_timeout=5.0, on_message=make_cb(1))
        mgrs.append(first)
        for i in (2, 3, 4):
            mgrs.append(PeerManager(0, my_id=i, bootstrap=[("127.0.0.1", first.port)],
                                    loss_rate=loss, heartbeat_interval=0.3, peer_timeout=5.0,
                                    on_message=make_cb(i)))
            time.sleep(0.15)
        assert wait_for(lambda: all(len(m.peer_ids()) == 3 for m in mgrs), 60)
        t0 = time.time()
        for k in range(per):
            for m in mgrs:
                m.broadcast_reliable(p.CHAT, str(k).encode())
        expected = per * 4 * 3
        wait_for(lambda: sum(len(v) for g in got.values() for v in g.values()) >= expected, 120)
        secs = time.time() - t0
        delivered = sum(len(v) for g in got.values() for v in g.values())
        in_order = all(v == list(range(per)) for g in got.values() for v in g.values())
        retx = sum(m.channel.stats["retransmits"] for m in mgrs)
        row = {"loss_percent": int(loss * 100), "messages_expected": expected,
               "messages_delivered": delivered, "in_order_no_duplicates": in_order,
               "seconds": round(secs, 2), "retransmissions": retx}
        print("  ", row)
        rows.append(row)
        close_all(mgrs)
    save("e5_chat_vs_loss.csv", rows)


EXPERIMENTS = {"e1": e1, "e2": e2, "e3": e3, "e4": e4, "e5": e5}

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--quick", action="store_true")
    ap.add_argument("--only", default="")
    ap.add_argument("--e2cfg", type=int, default=None, help=argparse.SUPPRESS)
    a = ap.parse_args()
    chosen = [x for x in a.only.split(",") if x] or list(EXPERIMENTS)
    t0 = time.time()
    try:
        for name in chosen:
            if name == "e2" and a.e2cfg is not None:
                e2(a.quick, a.e2cfg)
            else:
                EXPERIMENTS[name](a.quick)
    finally:
        shutil.rmtree(TMP, ignore_errors=True)
    print("finished in %.0f s. Now run: python tests/make_graphs.py" % (time.time() - t0))
