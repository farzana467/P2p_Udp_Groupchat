"""Peer discovery and membership (no central server).

Every peer runs a PeerManager that sits on top of ReliableChannel and provides:
  * Discovery  : JOIN is sent to bootstrap peers (host, port) and/or LAN-broadcast.
                 The bootstrap peer is only needed for the first contact; the JOIN_ACK
                 carries the member list and the new peer then contacts everyone itself.
  * Membership : every peer keeps its own peer table (id -> addr, name, last_seen).
  * Liveness   : HEARTBEAT (unreliable) every heartbeat_interval seconds. A peer silent
                 for peer_timeout seconds is declared crashed and removed.
  * Leaving    : leave() sends LEAVE (graceful); close() just stops (acts like a crash).
  * Callbacks  : on_peer_joined(info), on_peer_left(peer_id, reason).

Payloads are UTF-8 JSON:
  JOIN      {"name": str, "session": int}
  JOIN_ACK  {"name": str, "session": int, "members": [{"id","name","host","port"}, ...]}
  HEARTBEAT (empty)      LEAVE (empty)

A random 'session' number identifies one run of a peer. If a peer restarts (new session)
the sequence state kept for it is reset on both sides, so it can rejoin cleanly.
Limitation: a peer that the reliability layer declared failed must restart to rejoin.
Use ids that are unique per peer (default: random 31-bit number).
"""
import json
import random
import threading
import time

import protocol as p
from reliability import ReliableChannel


class PeerManager:
    def __init__(self, port, name="", my_id=None, bootstrap=None, broadcast_port=None,
                 on_message=None, on_peer_joined=None, on_peer_left=None,
                 loss_rate=0.0, heartbeat_interval=1.0, peer_timeout=5.0):
        self.my_id = my_id if my_id is not None else random.getrandbits(31)
        self.session = random.getrandbits(31)
        self.name = name or ("peer%d" % (self.my_id % 1000))
        self.bootstrap = [tuple(a) for a in (bootstrap or [])]
        self.broadcast_port = broadcast_port
        self.on_message = on_message
        self.on_peer_joined = on_peer_joined
        self.on_peer_left = on_peer_left
        self.heartbeat_interval = heartbeat_interval
        self.peer_timeout = peer_timeout

        self.lock = threading.RLock()
        self.peers = {}            # id -> {"id","name","addr","session","last_seen"}
        self.known_sessions = {}   # id -> last session seen
        self.wanted = {}           # id -> [addr, tries]  (members we still must contact)
        self.running = True
        self._last_join = 0.0

        self.channel = ReliableChannel(self.my_id, port, self._on_packet,
                                       self._on_channel_failed, loss_rate=loss_rate)
        self.port = self.channel.port
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

    # ------------------------------------------------------------ public API
    def get_peers(self):
        with self.lock:
            return [dict(v) for v in self.peers.values()]

    def peer_ids(self):
        with self.lock:
            return sorted(self.peers)

    def send_to(self, peer_id, msg_type, payload=b""):
        with self.lock:
            info = self.peers.get(peer_id)
        if info:
            return self.channel.send_reliable(info["addr"], msg_type, payload)

    def broadcast_reliable(self, msg_type, payload=b""):
        """Reliable send to every known peer (used for group chat)."""
        for info in self.get_peers():
            try:
                self.channel.send_reliable(info["addr"], msg_type, payload)
            except (ConnectionError, TimeoutError):
                pass

    def leave(self):
        """Graceful departure: tell everyone, then stop."""
        peers = self.get_peers()
        self.running = False        # stop heartbeats/JOIN handling first (no ghost re-adds)
        for info in peers:
            for _ in range(3):      # LEAVE is unreliable, repeat to survive loss
                self.channel.send_unreliable(info["addr"], p.LEAVE)
        time.sleep(0.1)
        self.close()

    def close(self):
        """Stop silently (other peers will detect this as a crash)."""
        self.running = False
        self.channel.close()

    # ------------------------------------------------------------ joining
    def _join_payload(self):
        return json.dumps({"name": self.name, "session": self.session}).encode()

    def _send_join(self, addr):
        self.channel.send_unreliable(addr, p.JOIN, self._join_payload())

    def _send_join_wave(self):
        for addr in self.bootstrap:
            self._send_join(addr)
        if self.broadcast_port:
            self._send_join(("255.255.255.255", self.broadcast_port))

    def _register(self, sid, addr, name, session):
        """Add/refresh a peer. Returns the info dict if it is newly added, else None."""
        with self.lock:
            known = self.known_sessions.get(sid)
            if known is not None and known != session:
                # peer restarted: forget old sequence numbers on both directions
                old = self.peers.get(sid)
                self.channel.reset_peer(peer_id=sid, addr=old["addr"] if old else addr)
                self.channel.reset_peer(addr=addr)
                self.peers.pop(sid, None)
            self.known_sessions[sid] = session
            self.wanted.pop(sid, None)
            is_new = sid not in self.peers
            info = {"id": sid, "name": name, "addr": addr, "session": session,
                    "last_seen": time.time()}
            self.peers[sid] = info
            return dict(info) if is_new else None

    def _handle_join(self, msg, addr):
        try:
            data = json.loads(msg["payload"].decode())
            session, name = int(data["session"]), str(data.get("name", ""))
        except Exception:
            return
        new = self._register(msg["sender_id"], addr, name, session)
        members = [{"id": i["id"], "name": i["name"], "host": i["addr"][0],
                    "port": i["addr"][1]} for i in self.get_peers()
                   if i["id"] != msg["sender_id"]]
        ack = json.dumps({"name": self.name, "session": self.session,
                          "members": members}).encode()
        try:
            self.channel.send_reliable(addr, p.JOIN_ACK, ack)
        except (ConnectionError, TimeoutError):
            pass
        if new and self.on_peer_joined:
            self.on_peer_joined(new)

    def _handle_join_ack(self, msg, addr):
        try:
            data = json.loads(msg["payload"].decode())
            session, name = int(data["session"]), str(data.get("name", ""))
            members = data.get("members", [])
        except Exception:
            return
        new = self._register(msg["sender_id"], addr, name, session)
        if new and self.on_peer_joined:
            self.on_peer_joined(new)
        with self.lock:
            for m in members:
                mid = int(m["id"])
                if mid != self.my_id and mid not in self.peers and mid not in self.wanted:
                    self.wanted[mid] = [(m["host"], int(m["port"])), 0]
        self._contact_wanted()

    def _contact_wanted(self):
        with self.lock:
            todo = [(mid, w[0]) for mid, w in self.wanted.items()]
            for mid in list(self.wanted):
                self.wanted[mid][1] += 1
                if self.wanted[mid][1] > 10:
                    del self.wanted[mid]
        for _, addr in todo:
            self._send_join(addr)

    # ------------------------------------------------------------ incoming
    def _on_packet(self, msg, addr):
        if not self.running:
            return
        t, sid = msg["type"], msg["sender_id"]
        if t == p.JOIN:
            self._handle_join(msg, addr)
        elif t == p.JOIN_ACK:
            self._handle_join_ack(msg, addr)
        elif t == p.HEARTBEAT:
            with self.lock:
                info = self.peers.get(sid)
                if info:
                    info["last_seen"] = time.time()
                    return
            self._send_join(addr)   # unknown sender: introduce ourselves
        elif t == p.LEAVE:
            self._remove(sid, "left")
        else:
            with self.lock:
                info = self.peers.get(sid)
                if info:
                    info["last_seen"] = time.time()
            if self.on_message:
                self.on_message(msg, addr)

    def _on_channel_failed(self, addr):
        with self.lock:
            ids = [i for i, v in self.peers.items() if v["addr"] == addr]
        for i in ids:
            self._remove(i, "unreachable")

    def _remove(self, sid, reason):
        with self.lock:
            info = self.peers.pop(sid, None)
        if info and self.on_peer_left:
            self.on_peer_left(sid, reason)

    # ------------------------------------------------------------ background loop
    def _loop(self):
        while self.running:
            now = time.time()
            peers = self.get_peers()
            for info in peers:
                self.channel.send_unreliable(info["addr"], p.HEARTBEAT)
                if now - info["last_seen"] > self.peer_timeout:
                    self._remove(info["id"], "timeout")
            if not peers and now - self._last_join >= self.heartbeat_interval:
                self._last_join = now
                self._send_join_wave()          # keep trying until someone answers
            self._contact_wanted()
            time.sleep(self.heartbeat_interval)
