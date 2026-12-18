"""Peer discovery and membership (no central server). JSON payloads:
  JOIN {"name","session"}  JOIN_ACK {"name","session","members":[{"id","name","host","port"}]}
  HEARTBEAT {"m": [[id, host, port], ...]}  (the sender's member list; may be empty)   LEAVE (empty)
Membership gossip: every heartbeat carries the sender's member list. A peer that learns of an
unknown live peer this way sends it a JOIN, so views that drifted apart (for example after
false timeouts) converge again without any central server.
"""
import json
import random
import threading
import time

import protocol as p
from reliability import ReliableChannel

# Seconds without any sign of life before a peer is removed ("left (timeout)").
# Design value in the report: 5.0. Raised to 15 minutes for an unstable hotspot demo.
# With 900.0 a real crash is only noticed after 15 minutes (use 30.0 to show recovery in a viva).
PEER_TIMEOUT = 900.0


class PeerManager:
    def __init__(self, port, name="", my_id=None, bootstrap=None, broadcast_port=None,
                 on_message=None, on_peer_joined=None, on_peer_left=None,
                 loss_rate=0.0, heartbeat_interval=1.0, peer_timeout=PEER_TIMEOUT):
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
        self.peers = {}
        self.known_sessions = {}
        self.names = {}            # id -> name, kept even after the peer left
        self.wanted = {}
        self.running = True
        self._last_join = 0.0

        self.channel = ReliableChannel(self.my_id, port, self._on_packet,
                                       self._on_channel_failed, loss_rate=loss_rate)
        self.port = self.channel.port
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

    def get_peers(self):
        with self.lock:
            return [dict(v) for v in self.peers.values()]

    def peer_name(self, peer_id, default=None):
        """Name of a peer (also for peers that have already left)."""
        with self.lock:
            return self.names.get(peer_id, default if default is not None else peer_id)

    def peer_ids(self):
        with self.lock:
            return sorted(self.peers)

    def send_to(self, peer_id, msg_type, payload=b""):
        with self.lock:
            info = self.peers.get(peer_id)
        if info:
            return self.channel.send_reliable(info["addr"], msg_type, payload)

    def broadcast_reliable(self, msg_type, payload=b""):
        for info in self.get_peers():
            try:
                self.channel.send_reliable(info["addr"], msg_type, payload)
            except (ConnectionError, TimeoutError):
                pass

    def leave(self):
        peers = self.get_peers()
        self.running = False
        for info in peers:
            for _ in range(3):
                self.channel.send_unreliable(info["addr"], p.LEAVE)
        time.sleep(0.1)
        self.close()

    def close(self):
        self.running = False
        self.channel.close()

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
        with self.lock:
            known = self.known_sessions.get(sid)
            if known is not None and known != session:
                old = self.peers.get(sid)
                self.channel.reset_peer(peer_id=sid, addr=old["addr"] if old else addr)
                self.channel.reset_peer(addr=addr)
                self.peers.pop(sid, None)
            self.known_sessions[sid] = session
            self.names[sid] = name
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

    def _learn_members(self, payload):
        """Heartbeat gossip: remember peers we do not know yet and contact them."""
        if not payload:
            return
        try:
            members = json.loads(payload.decode())["m"]
        except Exception:
            return
        with self.lock:
            for m in members[:30]:
                try:
                    mid, host, port = int(m[0]), str(m[1]), int(m[2])
                except Exception:
                    continue
                if mid != self.my_id and mid not in self.peers and mid not in self.wanted:
                    self.wanted[mid] = [(host, port), 0]

    def _contact_wanted(self):
        with self.lock:
            todo = [(mid, w[0]) for mid, w in self.wanted.items()]
            for mid in list(self.wanted):
                self.wanted[mid][1] += 1
                if self.wanted[mid][1] > 10:
                    del self.wanted[mid]
        for _, addr in todo:
            self._send_join(addr)

    def _on_packet(self, msg, addr):
        if not self.running:
            return
        t, sid = msg["type"], msg["sender_id"]
        if t == p.JOIN:
            self._handle_join(msg, addr)
        elif t == p.JOIN_ACK:
            self._handle_join_ack(msg, addr)
        elif t == p.HEARTBEAT:
            self._learn_members(msg["payload"])
            with self.lock:
                info = self.peers.get(sid)
                if info:
                    info["last_seen"] = time.time()
                    return
            self._send_join(addr)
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

    def _loop(self):
        while self.running:
            now = time.time()
            peers = self.get_peers()
            members = [[i["id"], i["addr"][0], i["addr"][1]] for i in peers[:30]]
            hb = json.dumps({"m": members}, separators=(",", ":")).encode() if members else b""
            for info in peers:
                self.channel.send_unreliable(info["addr"], p.HEARTBEAT, hb)
                # liveness = the newest sign of life of ANY kind (heartbeat, data, or ACK)
                last_sign = max(info["last_seen"], self.channel.last_rx.get(info["id"], 0.0))
                if now - last_sign > self.peer_timeout:
                    self._remove(info["id"], "timeout")
            if not peers and now - self._last_join >= self.heartbeat_interval:
                self._last_join = now
                self._send_join_wave()
            self._contact_wanted()
            time.sleep(self.heartbeat_interval)