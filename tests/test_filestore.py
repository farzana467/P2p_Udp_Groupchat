"""Tests for chunk storage, replication, multi-source download and fault tolerance.
Run:  python tests/test_filestore.py      (takes about 1-2 minutes)"""
import hashlib
import os
import random
import sys
import tempfile
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from filestore import FileNode, placement

FAST = dict(heartbeat_interval=0.3, peer_timeout=2.0, rebalance_grace=1.5, loop_interval=0.5)
TMP = tempfile.mkdtemp(prefix="p2p_test_")


def wait_for(cond, timeout=30.0):
    t0 = time.time()
    while time.time() - t0 < timeout:
        if cond():
            return True
        time.sleep(0.2)
    return False


def make_file(name, size, seed):
    path = os.path.join(TMP, name)
    rnd = random.Random(seed)
    with open(path, "wb") as f:
        f.write(bytes(rnd.getrandbits(8) for _ in range(size)))
    return path


def sha_file(path):
    with open(path, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


def make_nodes(n, prefix="node"):
    first = FileNode(0, os.path.join(TMP, prefix + "1"), my_id=1, **FAST)
    nodes = [first]
    boot = [("127.0.0.1", first.port)]
    for i in range(2, n + 1):
        nodes.append(FileNode(0, os.path.join(TMP, "%s%d" % (prefix, i)), my_id=i,
                              bootstrap=boot, **FAST))
        time.sleep(0.2)
    assert wait_for(lambda: all(len(x.pm.peer_ids()) == n - 1 for x in nodes), 15)
    return nodes


def copies(nodes, fid, n_chunks):
    """chunk index -> number of live nodes whose disk really holds it."""
    return [sum(1 for x in nodes if i in x.local.get(fid, ())) for i in range(n_chunks)]


def test_placement_deterministic():
    a = placement("abc", 5, [1, 2, 3, 4])
    assert a == placement("abc", 5, [4, 3, 2, 1]) and len(set(a)) == 2


def test_publish_alone_then_peers_join_cleanup():
    """Publisher is alone (holds every chunk). After 3 peers join it must hand chunks over
    and drop its extras, so nobody keeps the whole file and every chunk has >= 2 copies."""
    first = FileNode(0, os.path.join(TMP, "g1"), my_id=1, **FAST)
    path = make_file("C.bin", 2 * 1024 * 1024, 3)
    fid = first.publish(path)
    n = first.manifests[fid]["n"]
    assert len(first.local[fid]) == n
    boot = [("127.0.0.1", first.port)]
    nodes = [first] + [FileNode(0, os.path.join(TMP, "g%d" % i), my_id=i, bootstrap=boot, **FAST)
                       for i in (2, 3, 4)]

    def balanced():
        c = copies(nodes, fid, n)
        return min(c) >= 2 and all(len(x.local.get(fid, ())) < n for x in nodes)
    assert wait_for(balanced, 90), (copies(nodes, fid, n), [len(x.local.get(fid, ())) for x in nodes])
    print("  chunks per peer after cleanup:", [len(x.local.get(fid, ())) for x in nodes])
    for x in nodes:
        x.close()


# state shared by the following tests
S = {}


def test_publish_replication_no_full_copy():
    nodes = make_nodes(4)
    S["nodes"] = nodes
    S["files"] = {}
    for name, seed in (("A.bin", 1), ("B.bin", 2)):
        path = make_file(name, 2 * 1024 * 1024 + 123, seed)       # a bit over 2 MB
        fid = nodes[0].publish(path)
        S["files"][name] = (path, fid, sha_file(path))
    assert wait_for(lambda: all(len(x.list_files()) == 2 for x in nodes), 15)
    for name, (path, fid, _) in S["files"].items():
        n = nodes[0].manifests[fid]["n"]
        assert wait_for(lambda: min(copies(nodes, fid, n)) >= 2, 20), (name, copies(nodes, fid, n))
        for x in nodes:
            held = len(x.local.get(fid, ()))
            assert held < n, "peer %d holds the complete file %s" % (x.my_id, name)
        print("  %s: %d chunks, copies per chunk min=%d, chunks per peer=%s" % (
            name, n, min(copies(nodes, fid, n)), [len(x.local.get(fid, ())) for x in nodes]))


def test_multi_source_download_integrity():
    nodes = S["nodes"]
    path, fid, digest = S["files"]["A.bin"]
    dest = os.path.join(TMP, "dl_A.bin")
    st = nodes[3].download("A.bin", dest)
    assert sha_file(dest) == digest
    remote = [k for k in st["chunks_by_source"] if k != "local"]
    assert len(remote) >= 2, st
    print("  ", st)


def test_peer_crash_during_download():
    nodes = S["nodes"]
    path, fid, digest = S["files"]["B.bin"]
    dest = os.path.join(TMP, "dl_B.bin")
    killed = []

    def progress(done, total):
        if done >= 3 and not killed:
            killed.append(1)
            nodes[1].close()              # source peer 2 crashes mid-download
            print("  >>> peer 2 crashed after %d/%d chunks" % (done, total))

    st = nodes[3].download("B.bin", dest, request_timeout=2.0, progress=progress)
    assert killed and sha_file(dest) == digest
    print("  ", st)
    S["alive"] = [nodes[0], nodes[2], nodes[3]]


def test_rereplication_after_crash_and_join_takeover():
    alive = S["alive"]
    # after peer 2 died: every chunk must again be on >= 2 of the 3 live peers
    for name, (path, fid, _) in S["files"].items():
        n = alive[0].manifests[fid]["n"]
        ok = wait_for(lambda: min(copies(alive, fid, n)) >= 2, 90)
        assert ok, (name, "re-replication incomplete", min(copies(alive, fid, n)))
    print("  re-replication restored 2 copies of every chunk")
    # a new peer joins and takes over its share
    boot = [("127.0.0.1", alive[0].port)]
    new = FileNode(0, os.path.join(TMP, "node5"), my_id=5, bootstrap=boot, **FAST)
    alive.append(new)
    assert wait_for(lambda: len(new.list_files()) == 2, 15)
    fid = S["files"]["A.bin"][1]
    n = new.manifests[fid]["n"]
    assert wait_for(lambda: len(new.local.get(fid, ())) > 0, 60), "new peer took no chunks"
    print("  new peer took over %d/%d chunks of A.bin" % (len(new.local[fid]), n))
    dest = os.path.join(TMP, "dl_A2.bin")
    new.download("A.bin", dest)
    assert sha_file(dest) == S["files"]["A.bin"][2]
    for x in alive:
        x.close()


if __name__ == "__main__":
    for t in (test_placement_deterministic, test_publish_alone_then_peers_join_cleanup,
              test_publish_replication_no_full_copy,
              test_multi_source_download_integrity, test_peer_crash_during_download,
              test_rereplication_after_crash_and_join_takeover):
        print("running", t.__name__)
        t()
        print("  OK")
    print("all filestore tests passed")
