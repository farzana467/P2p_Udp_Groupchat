"""Distributed file storage + multi-source download (no central server, no central storage).

Built on PeerManager (discovery.py) and ReliableChannel (reliability.py).

Design
  * A shared file is split into fixed-size chunks (default 16 KB). A manifest describes it:
    file id, name, size, chunk size, number of chunks, SHA-256 of the whole file and a hash
    for every chunk. Manifests are sent to all peers (FILE_LIST) and to every peer that joins.
  * Placement: every chunk is stored on REPLICAS (default 2) peers chosen by rendezvous
    (highest-random-weight) hashing of (file id, chunk index, peer id). Every peer can compute
    this locally, so no coordinator is needed. With >= 3 peers no peer holds a whole file.
  * publish() pushes each chunk to its replica peers (CHUNK_DATA with op "store").
  * Each peer periodically announces which chunks it holds (CHUNK_MAP). This is how others
    know where chunks are.
  * Joining peer: gets manifests from existing peers, then a background rebalance loop fetches
    the chunks it is now responsible for ("takes over its share").
  * Cleanup: a peer deletes chunks it is not responsible for once 2 other peers hold them,
    so a peer that published while alone does not keep a complete copy.
  * Re-replication: when a peer leaves/crashes the placement is recomputed from the remaining
    peers, so the new responsible peers fetch the missing replicas automatically.
  * download(): chunks are requested in parallel from different holders (CHUNK_REQUEST ->
    CHUNK_DATA op "data"), chosen by least outstanding requests. Each chunk is verified
    against the manifest hash and the final file against the whole-file SHA-256. If a source
    times out, errors or leaves, the chunk is retried on another replica.

Wire formats (all carried inside reliable packets)
  Blob fragment payload: !I msg_id, !H frag_index, !H frag_count, then up to 1392 data bytes.
    FILE_LIST   blob content: JSON {"files": [manifest, ...]}
    CHUNK_MAP   blob content: JSON {"inv": {file_id: [chunk_index, ...]}}
    CHUNK_DATA  blob content: JSON header + b"\\n" + raw chunk bytes
                header: {"op": "store"|"data", "f": file_id, "c": index, "h": hash32,
                         "r": request_id, "ok": bool}
  CHUNK_REQUEST (single packet): JSON {"f": file_id, "c": index, "r": request_id}
"""
import hashlib
import json
import os
import queue
import random
import struct
import threading
import time
from collections import Counter, defaultdict

import protocol as p
from discovery import PeerManager

CHUNK_SIZE = 16384
REPLICAS = 2
HASH_LEN = 32                      # hex chars of SHA-256 kept per chunk
BLOB_HDR = "!IHH"
BLOB_HDR_SIZE = struct.calcsize(BLOB_HDR)
BLOB_DATA = p.MAX_PAYLOAD - BLOB_HDR_SIZE


def sha(data):
    return hashlib.sha256(data).hexdigest()


def placement(fid, idx, peer_ids, replicas=REPLICAS):
    """Rendezvous hashing: the 'replicas' peers with the highest score for this chunk."""
    ranked = sorted(peer_ids, reverse=True,
                    key=lambda pid: hashlib.sha256(("%s:%d:%d" % (fid, idx, pid)).encode()).digest())
    return ranked[:replicas]


def build_manifest(path, chunk_size=CHUNK_SIZE):
    """Read a file once; returns (manifest, list_of_chunks)."""
    chunks, whole = [], hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            c = f.read(chunk_size)
            if not c:
                break
            whole.update(c)
            chunks.append(c)
    digest = whole.hexdigest()
    manifest = {"fid": digest[:16], "name": os.path.basename(path),
                "size": sum(len(c) for c in chunks), "chunk_size": chunk_size,
                "n": len(chunks), "sha256": digest,
                "chunks": [sha(c)[:HASH_LEN] for c in chunks]}
    return manifest, chunks


class FileNode:
    def __init__(self, port, storage_dir, name="", my_id=None, bootstrap=None,
                 broadcast_port=None, loss_rate=0.0, replicas=REPLICAS,
                 heartbeat_interval=1.0, peer_timeout=5.0, rebalance_grace=3.0,
                 loop_interval=1.0, service_threads=4, fetch_threads=4):
        self.storage_dir = storage_dir
        os.makedirs(storage_dir, exist_ok=True)
        self.replicas = replicas
        self.rebalance_grace = rebalance_grace
        self.loop_interval = loop_interval

        self.lock = threading.RLock()
        self.manifests = {}        # fid -> manifest
        self.manifest_time = {}    # fid -> time first seen
        self.local = defaultdict(set)      # fid -> chunk indexes stored here
        self.remote_inv = {}       # peer id -> {fid: set(idx)}
        self._frags = {}           # (sender, msg_id) -> {"count","parts","t"}
        self._pending = {}         # request id -> {"event","result","peer"}
        self._inflight = Counter()
        self._fetching = set()
        self._suspect = {}         # peer id -> time until which we avoid it
        self._ids = 0
        self._inv_dirty = True
        self._last_inv = 0.0
        self.running = True
        self.stats = Counter()
        self._scan_storage()

        self._serve_q = queue.Queue()   # answering other peers (must never be starved)
        self._fetch_q = queue.Queue()   # our own background re-replication fetches
        self._gc_since = {}             # (fid, idx) -> time a chunk first looked deletable
        self.pm = PeerManager(port, name=name, my_id=my_id, bootstrap=bootstrap,
                              broadcast_port=broadcast_port, on_message=self._on_message,
                              on_peer_joined=self._on_joined, on_peer_left=self._on_left,
                              loss_rate=loss_rate, heartbeat_interval=heartbeat_interval,
                              peer_timeout=peer_timeout)
        self.my_id = self.pm.my_id
        self.channel = self.pm.channel
        self.port = self.pm.port
        self._threads = [threading.Thread(target=self._service, args=(self._serve_q,), daemon=True)
                         for _ in range(service_threads)]
        self._threads += [threading.Thread(target=self._service, args=(self._fetch_q,), daemon=True)
                          for _ in range(fetch_threads)]
        self._threads.append(threading.Thread(target=self._loop, daemon=True))
        for t in self._threads:
            t.start()

    # ------------------------------------------------------------ storage helpers
    def _chunk_path(self, fid, idx):
        return os.path.join(self.storage_dir, "%s_%d.chunk" % (fid, idx))

    def _scan_storage(self):
        for fn in os.listdir(self.storage_dir):
            if fn.endswith(".chunk") and "_" in fn:
                fid, idx = fn[:-6].rsplit("_", 1)
                if idx.isdigit():
                    self.local[fid].add(int(idx))

    def _store_chunk(self, fid, idx, data):
        path = self._chunk_path(fid, idx)
        with open(path + ".tmp", "wb") as f:
            f.write(data)
        os.replace(path + ".tmp", path)
        with self.lock:
            self.local[fid].add(idx)
            self._inv_dirty = True

    def _read_chunk(self, fid, idx):
        try:
            with open(self._chunk_path(fid, idx), "rb") as f:
                return f.read()
        except OSError:
            return None

    def _next_id(self):
        with self.lock:
            self._ids += 1
            return self._ids

    # ------------------------------------------------------------ blobs (fragmentation)
    def _send_blob(self, addr, msg_type, data):
        mid = self._next_id()
        parts = [data[i:i + BLOB_DATA] for i in range(0, len(data), BLOB_DATA)] or [b""]
        for i, part in enumerate(parts):
            self.channel.send_reliable(addr, msg_type,
                                       struct.pack(BLOB_HDR, mid, i, len(parts)) + part,
                                       timeout=5)

    def _blob_add(self, msg):
        pl = msg["payload"]
        if len(pl) < BLOB_HDR_SIZE:
            return None
        mid, i, count = struct.unpack(BLOB_HDR, pl[:BLOB_HDR_SIZE])
        key = (msg["sender_id"], mid)
        with self.lock:
            e = self._frags.setdefault(key, {"count": count, "parts": {}, "t": time.time()})
            e["parts"][i] = pl[BLOB_HDR_SIZE:]
            if len(e["parts"]) < e["count"]:
                return None
            del self._frags[key]
        return b"".join(e["parts"][k] for k in range(e["count"]))

    # ------------------------------------------------------------ peer callbacks
    def _addr_of(self, pid):
        with self.pm.lock:
            info = self.pm.peers.get(pid)
            return info["addr"] if info else None

    def _on_joined(self, info):
        with self.lock:
            self._inv_dirty = True
        self._serve_q.put(lambda: self._send_manifests(info["addr"]))

    def _on_left(self, pid, reason):
        with self.lock:
            self.remote_inv.pop(pid, None)
            for pend in self._pending.values():
                if pend["peer"] == pid:
                    pend["event"].set()

    def _send_manifests(self, addr):
        with self.lock:
            files = list(self.manifests.values())
        if files:
            try:
                self._send_blob(addr, p.FILE_LIST, json.dumps({"files": files}).encode())
            except (ConnectionError, TimeoutError):
                pass

    # ------------------------------------------------------------ incoming messages
    def _on_message(self, msg, addr):
        t, sender = msg["type"], msg["sender_id"]
        if t == p.CHUNK_REQUEST:
            try:
                r = json.loads(msg["payload"].decode())
                self._serve_q.put(lambda: self._serve(addr, r["f"], int(r["c"]), r.get("r", 0)))
            except Exception:
                pass
            return
        if t not in (p.FILE_LIST, p.CHUNK_MAP, p.CHUNK_DATA):
            return
        blob = self._blob_add(msg)
        if blob is None:
            return
        try:
            if t == p.FILE_LIST:
                for m in json.loads(blob.decode())["files"]:
                    with self.lock:
                        if m["fid"] not in self.manifests:
                            self.manifests[m["fid"]] = m
                            self.manifest_time[m["fid"]] = time.time()
            elif t == p.CHUNK_MAP:
                inv = json.loads(blob.decode())["inv"]
                with self.lock:
                    self.remote_inv[sender] = {f: set(v) for f, v in inv.items()}
            else:
                self._on_chunk_data(sender, blob)
        except Exception as e:
            print("[filestore] bad message:", repr(e))

    def _on_chunk_data(self, sender, blob):
        head, _, data = blob.partition(b"\n")
        hdr = json.loads(head.decode())
        if hdr.get("op") == "store":
            fid, idx = hdr["f"], int(hdr["c"])
            if sha(data)[:HASH_LEN] != hdr.get("h"):
                return
            m = self.manifests.get(fid)
            if m and m["chunks"][idx] != hdr["h"]:
                return
            self._store_chunk(fid, idx, data)
            self.stats["chunks_stored_by_push"] += 1
        else:
            with self.lock:
                pend = self._pending.get(hdr.get("r"))
            if pend is not None:
                pend["result"] = data if hdr.get("ok") else None
                pend["event"].set()

    def _serve(self, addr, fid, idx, rid):
        data = self._read_chunk(fid, idx)
        hdr = {"op": "data", "f": fid, "c": idx, "r": rid, "ok": data is not None}
        try:
            self._send_blob(addr, p.CHUNK_DATA, json.dumps(hdr).encode() + b"\n" + (data or b""))
            self.stats["chunks_served"] += 1
        except (ConnectionError, TimeoutError):
            pass

    # ------------------------------------------------------------ publishing
    def publish(self, path):
        """Split a file and distribute its chunks to REPLICAS peers each. Returns file id."""
        manifest, chunks = build_manifest(path)
        fid = manifest["fid"]
        with self.lock:
            self.manifests[fid] = manifest
            self.manifest_time[fid] = time.time()
        peers = self.pm.get_peers()
        blob = json.dumps({"files": [manifest]}).encode()
        for info in peers:
            try:
                self._send_blob(info["addr"], p.FILE_LIST, blob)
            except (ConnectionError, TimeoutError):
                pass
        members = [self.my_id] + [i["id"] for i in peers]
        addrs = {i["id"]: i["addr"] for i in peers}
        for idx, data in enumerate(chunks):
            for target in placement(fid, idx, members, self.replicas):
                if target == self.my_id:
                    self._store_chunk(fid, idx, data)
                    continue
                hdr = {"op": "store", "f": fid, "c": idx, "h": manifest["chunks"][idx]}
                try:
                    self._send_blob(addrs[target], p.CHUNK_DATA,
                                    json.dumps(hdr).encode() + b"\n" + data)
                except (ConnectionError, TimeoutError):
                    pass     # rebalance will re-replicate later
        return fid

    # ------------------------------------------------------------ queries
    def list_files(self):
        with self.lock:
            return [dict(m) for m in self.manifests.values()]

    def find_manifest(self, name):
        with self.lock:
            for m in self.manifests.values():
                if name in (m["name"], m["fid"]):
                    return m
        return None

    def chunk_holders(self, fid):
        """chunk index -> sorted peer ids known to hold it (from announcements + local)."""
        out = defaultdict(set)
        with self.lock:
            for idx in self.local.get(fid, ()):
                out[idx].add(self.my_id)
            for pid, inv in self.remote_inv.items():
                for idx in inv.get(fid, ()):
                    out[idx].add(pid)
        return {i: sorted(v) for i, v in out.items()}

    def _candidates(self, fid, idx):
        alive = set(self.pm.peer_ids())
        now = time.time()
        with self.lock:
            holders = [pid for pid, inv in self.remote_inv.items()
                       if pid in alive and idx in inv.get(fid, ())]
            if not holders:     # no announcement yet: fall back to computed placement
                holders = [x for x in placement(fid, idx, list(alive) + [self.my_id],
                                                self.replicas) if x in alive]
            good = [h for h in holders if self._suspect.get(h, 0) < now]
        return good or holders

    # ------------------------------------------------------------ requesting chunks
    def _request_chunk(self, peer, fid, idx, timeout):
        addr = self._addr_of(peer)
        if addr is None:
            return None
        rid = self._next_id()
        pend = {"event": threading.Event(), "result": None, "peer": peer}
        with self.lock:
            self._pending[rid] = pend
            self._inflight[peer] += 1
        try:
            payload = json.dumps({"f": fid, "c": idx, "r": rid}).encode()
            try:
                self.channel.send_reliable(addr, p.CHUNK_REQUEST, payload, timeout=2)
            except (ConnectionError, TimeoutError):
                return None
            deadline = time.time() + timeout
            while time.time() < deadline:
                if pend["event"].wait(0.1):
                    break
                if peer not in self.pm.peer_ids():
                    break
            return pend["result"]
        finally:
            with self.lock:
                self._pending.pop(rid, None)
                self._inflight[peer] -= 1

    def _fetch_verified(self, m, idx, peer, timeout):
        data = self._request_chunk(peer, m["fid"], idx, timeout)
        if data is not None and sha(data)[:HASH_LEN] == m["chunks"][idx]:
            return data
        with self.lock:
            self._suspect[peer] = time.time() + 8.0     # avoid this peer for a while
        return None

    # ------------------------------------------------------------ download
    def download(self, name, dest, workers=8, timeout=120.0, request_timeout=3.0,
                 progress=None):
        """Download a shared file by fetching chunks in parallel from several peers."""
        m = self.find_manifest(name)
        if m is None:
            raise KeyError("unknown file: %s" % name)
        fid, n = m["fid"], m["n"]
        todo = queue.Queue()
        for i in range(n):
            todo.put(i)
        chunks, by_source = {}, Counter()
        bad = defaultdict(set)
        attempts = Counter()
        lock = threading.Lock()
        errors = []
        t0 = time.time()
        retries = [0]

        def finished():
            with lock:
                return len(chunks) == n or bool(errors)

        def worker():
            while not finished():
                try:
                    idx = todo.get(timeout=0.2)
                except queue.Empty:
                    continue
                if time.time() - t0 > timeout:
                    with lock:
                        errors.append("timeout")
                    return
                data, src = None, None
                if idx in self.local.get(fid, ()):
                    d = self._read_chunk(fid, idx)
                    if d is not None and sha(d)[:HASH_LEN] == m["chunks"][idx]:
                        data, src = d, "local"
                if data is None:
                    cands = [c for c in self._candidates(fid, idx) if c not in bad[idx]]
                    if not cands:
                        bad[idx].clear()
                        time.sleep(0.3)
                        todo.put(idx)
                        continue
                    with self.lock:
                        src = min(cands, key=lambda c: (self._inflight[c], random.random()))
                    data = self._fetch_verified(m, idx, src, request_timeout)
                if data is None:
                    bad[idx].add(src)
                    with lock:
                        retries[0] += 1
                        attempts[idx] += 1
                        if attempts[idx] > 40:
                            errors.append("chunk %d unavailable" % idx)
                    todo.put(idx)
                    continue
                with lock:
                    chunks[idx] = data
                    by_source[src] += 1
                    done = len(chunks)
                if progress:
                    progress(done, n)

        threads = [threading.Thread(target=worker, daemon=True) for _ in range(workers)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        if errors or len(chunks) != n:
            raise RuntimeError("download failed: %s" % (errors or "incomplete"))
        blob = b"".join(chunks[i] for i in range(n))
        if sha(blob) != m["sha256"]:
            raise RuntimeError("integrity check failed (SHA-256 mismatch)")
        with open(dest, "wb") as f:
            f.write(blob)
        secs = max(time.time() - t0, 1e-6)
        return {"name": m["name"], "size": m["size"], "seconds": round(secs, 2),
                "throughput_KBps": round(m["size"] / 1024 / secs, 1),
                "chunks_by_source": dict(by_source), "retries": retries[0]}

    # ------------------------------------------------------------ background work
    def _service(self, q):
        while self.running:
            try:
                job = q.get(timeout=0.3)
            except queue.Empty:
                continue
            try:
                job()
            except Exception as e:
                print("[filestore] job error:", repr(e))

    def _loop(self):
        while self.running:
            try:
                self._announce_inventory()
                self._rebalance()
                self._cleanup()
            except Exception as e:
                print("[filestore] loop error:", repr(e))
            time.sleep(self.loop_interval)

    def _announce_inventory(self):
        now = time.time()
        with self.lock:
            if not (self._inv_dirty or now - self._last_inv > 5.0):
                return
            self._inv_dirty = False
            self._last_inv = now
            inv = {f: sorted(s) for f, s in self.local.items() if s}
        blob = json.dumps({"inv": inv}).encode()
        for info in self.pm.get_peers():
            try:
                self._send_blob(info["addr"], p.CHUNK_MAP, blob)
            except (ConnectionError, TimeoutError):
                pass

    def _rebalance(self):
        """Take over chunks this peer is responsible for (join) and restore lost replicas."""
        members = [self.my_id] + self.pm.peer_ids()
        now = time.time()
        with self.lock:
            files = [(f, m) for f, m in self.manifests.items()
                     if now - self.manifest_time.get(f, now) >= self.rebalance_grace]
        for fid, m in files:
            for idx in range(m["n"]):
                if self.my_id not in placement(fid, idx, members, self.replicas):
                    continue
                with self.lock:
                    if idx in self.local[fid] or (fid, idx) in self._fetching:
                        continue
                    if not any(idx in inv.get(fid, ()) for inv in self.remote_inv.values()):
                        continue
                    self._fetching.add((fid, idx))
                self._fetch_q.put(lambda f=fid, i=idx, mm=m: self._fetch_job(mm, i))
        self._drop_extra_copies(files, members)

    def _drop_extra_copies(self, files, members):
        """Free storage: delete a chunk this peer is not responsible for, but only when at
        least 'replicas' OTHER live peers announce that they hold it (data is never lost)."""
        alive = set(members)
        for fid, m in files:
            with self.lock:
                mine = list(self.local.get(fid, ()))
            for idx in mine:
                if self.my_id in placement(fid, idx, members, self.replicas):
                    continue
                with self.lock:
                    others = sum(1 for pid, inv in self.remote_inv.items()
                                 if pid in alive and idx in inv.get(fid, ()))
                    if others < self.replicas:
                        self._gc_since.pop((fid, idx), None)
                        continue
                    # announcements can be stale: require the condition to hold for 3 s
                    since = self._gc_since.setdefault((fid, idx), time.time())
                    if time.time() - since < 3.0:
                        continue
                    self._gc_since.pop((fid, idx), None)
                    self.local[fid].discard(idx)
                    self._inv_dirty = True
                try:
                    os.remove(self._chunk_path(fid, idx))
                except OSError:
                    pass
                self.stats["chunks_dropped"] += 1

    def _fetch_job(self, m, idx):
        fid = m["fid"]
        try:
            for src in self._candidates(fid, idx):
                data = self._fetch_verified(m, idx, src, 3.0)
                if data is not None:
                    self._store_chunk(fid, idx, data)
                    self.stats["chunks_rebalanced"] += 1
                    return
        finally:
            with self.lock:
                self._fetching.discard((fid, idx))

    def _cleanup(self):
        now = time.time()
        with self.lock:
            for k in [k for k, e in self._frags.items() if now - e["t"] > 60]:
                del self._frags[k]

    # ------------------------------------------------------------ shutdown
    def leave(self):
        self.running = False
        self.pm.leave()

    def close(self):
        self.running = False
        self.pm.close()
