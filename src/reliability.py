"""Reliability layer: TCP-like reliable, in-order, duplicate-free delivery over UDP.

Failure handling: when a peer is silent for silence_timeout seconds (and retries ran out) it is
reported through on_peer_failed, but its stream is NOT destroyed: unacknowledged packets are kept
and one probe is sent every PROBE_INTERVAL seconds. When any packet from the peer arrives again,
retransmission resumes and ordering/exactly-once delivery continue without a reset.

Mechanisms (congestion control is intentionally omitted, as allowed):
  * Per-destination sequence numbers (start at 1) on every reliable packet.
  * Per-packet ACKs (selective acknowledgement: ack_num = seq being acknowledged).
  * Retransmission timer with RTT estimation (EWMA, Karn's rule) and
    exponential backoff; peer declared failed after max_retries.
  * Sliding send window (max unacknowledged packets per destination).
  * Receiver buffers out-of-order packets, drops duplicates (but re-ACKs them),
    and delivers to the application strictly in sequence order per sender.
  * Optional simulated packet loss (loss_rate) for testing on one machine.
"""
import random
import socket
import sys
import threading
import time

import protocol as p

RECV_WINDOW = 256      # max distance ahead of 'expected' we are willing to buffer
INITIAL_RTO = 0.4      # seconds
MIN_RTO = 0.15
MAX_RTO = 1.0
PROBE_INTERVAL = 5.0   # a peer declared failed is probed this often (its stream is kept)


def disable_udp_connreset(sock):
    """Windows only: stop ICMP 'port unreachable' from breaking recvfrom."""
    if sys.platform != "win32":
        return
    try:
        import ctypes
        false_val = ctypes.c_ulong(0)
        returned = ctypes.c_ulong(0)
        ctypes.windll.ws2_32.WSAIoctl(
            ctypes.c_size_t(sock.fileno()), 0x9800000C,
            ctypes.byref(false_val), 4, None, 0,
            ctypes.byref(returned), None, None)
    except Exception:
        pass


class _SendState:
    def __init__(self):
        self.next_seq = 1
        self.pending = {}      # seq -> [packet, first_sent, last_sent, retries]
        self.srtt = None
        self.rttvar = None
        self.rto = INITIAL_RTO
        self.last_heard = time.time()   # last time this peer sent us anything
        self.failed = False             # gave up for now; stream is kept and probed
        self.last_probe = 0.0


class _RecvState:
    def __init__(self):
        self.expected = 1
        self.buffer = {}       # seq -> msg


class ReliableChannel:
    def __init__(self, my_id, port, on_message, on_peer_failed=None,
                 loss_rate=0.0, window=32, max_retries=8, silence_timeout=10.0,
                 host="0.0.0.0"):
        self.my_id = my_id
        self.on_message = on_message
        self.on_peer_failed = on_peer_failed
        self.loss_rate = loss_rate
        self.window = window
        self.max_retries = max_retries
        self.silence_timeout = silence_timeout

        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        disable_udp_connreset(self.sock)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        for opt in (socket.SO_RCVBUF, socket.SO_SNDBUF):
            try:   # big buffers: bursts of fragments must not be dropped by the OS
                self.sock.setsockopt(socket.SOL_SOCKET, opt, 4 * 1024 * 1024)
            except OSError:
                pass
        self.sock.bind((host, port))
        self.sock.settimeout(0.2)
        self.port = self.sock.getsockname()[1]

        self.cond = threading.Condition()
        self.last_rx = {}      # sender id -> time of the last valid packet of ANY kind
        self.send_state = {}   # addr -> _SendState
        self.recv_state = {}   # sender_id -> _RecvState
        self.running = True
        self.stats = {"sent": 0, "retransmits": 0, "acks_rx": 0,
                      "delivered": 0, "duplicates": 0, "sim_dropped": 0}

        self._threads = [
            threading.Thread(target=self._recv_loop, daemon=True),
            threading.Thread(target=self._retransmit_loop, daemon=True),
        ]
        for t in self._threads:
            t.start()

    # ------------------------------------------------------------ sending
    def _raw_send(self, pkt, addr):
        if self.loss_rate and random.random() < self.loss_rate:
            self.stats["sim_dropped"] += 1
            return
        try:
            self.sock.sendto(pkt, addr)
        except OSError:
            pass

    def send_unreliable(self, addr, msg_type, payload=b""):
        """Fire-and-forget (heartbeat, discovery). No ACK, no retransmission."""
        self._raw_send(p.pack(msg_type, self.my_id, 0, 0, payload), addr)

    def send_reliable(self, addr, msg_type, payload=b"", timeout=30.0):
        """Queue a reliable packet. Blocks while the send window is full.
        Raises TimeoutError if the window stays full for 'timeout' seconds."""
        addr = (addr[0], addr[1])
        deadline = time.time() + timeout
        with self.cond:
            st = self.send_state.setdefault(addr, _SendState())
            while len(st.pending) >= self.window:
                if not self.running:
                    raise ConnectionError("channel closed")
                if st.failed:
                    raise ConnectionError("peer %s is not answering" % (addr,))
                if time.time() > deadline:
                    raise TimeoutError("send window full")
                self.cond.wait(0.1)
                st = self.send_state.setdefault(addr, _SendState())
            if not st.pending:
                st.last_heard = time.time()   # silence is measured from now
            seq = st.next_seq
            st.next_seq += 1
            pkt = p.pack(msg_type, self.my_id, seq, 0, payload, p.FLAG_RELIABLE)
            now = time.time()
            st.pending[seq] = [pkt, now, now, 0]
            self.stats["sent"] += 1
        self._raw_send(pkt, addr)
        return seq

    def wait_all_acked(self, timeout=30.0):
        """Block until nothing is awaiting an ACK. True if all were acked."""
        deadline = time.time() + timeout
        with self.cond:
            while any(st.pending for st in self.send_state.values() if not st.failed):
                if time.time() > deadline:
                    return False
                self.cond.wait(0.1)
            return not any(st.failed for st in self.send_state.values())

    def pending_count(self, addr=None):
        with self.cond:
            if addr is not None:
                st = self.send_state.get((addr[0], addr[1]))
                return len(st.pending) if st else 0
            return sum(len(s.pending) for s in self.send_state.values())

    def reset_peer(self, peer_id=None, addr=None):
        """Forget sequence state for a (re)joining peer. Pass its id and/or addr."""
        with self.cond:
            if peer_id is not None:
                self.recv_state.pop(peer_id, None)
            if addr is not None:
                self.send_state.pop((addr[0], addr[1]), None)
            self.cond.notify_all()

    # ------------------------------------------------------------ receiving
    def _recv_loop(self):
        while self.running:
            try:
                data, addr = self.sock.recvfrom(4096)
            except socket.timeout:
                continue
            except ConnectionResetError:
                continue
            except OSError:
                break
            if self.loss_rate and random.random() < self.loss_rate:
                self.stats["sim_dropped"] += 1
                continue
            msg = p.unpack(data)
            if msg is None:
                continue
            if msg["sender_id"] == self.my_id:
                continue  # our own broadcast echoing back
            now = time.time()
            self.last_rx[msg["sender_id"]] = now      # ACKs and data count as liveness too
            st = self.send_state.get(addr)
            if st:
                st.last_heard = now
                if st.failed:                          # peer is back: resume, nothing was lost
                    with self.cond:
                        st.failed = False
                        for e in st.pending.values():
                            e[2], e[3] = 0.0, 1     # retransmit now; no RTT sample (Karn)
            if msg["type"] == p.ACK:
                self._handle_ack(addr, msg["ack"])
            elif msg["flags"] & p.FLAG_RELIABLE:
                self._handle_reliable(addr, msg)
            else:
                self._deliver(msg, addr)

    def _deliver(self, msg, addr):
        try:
            self.on_message(msg, addr)
        except Exception as e:  # never let app bugs kill the network thread
            print("[reliability] on_message error:", repr(e))

    def _handle_ack(self, addr, seq):
        with self.cond:
            st = self.send_state.get(addr)
            if not st:
                return
            e = st.pending.pop(seq, None)
            if e is None:
                return
            self.stats["acks_rx"] += 1
            if e[3] == 0:  # Karn's rule: sample RTT only if never retransmitted
                rtt = time.time() - e[1]
                if st.srtt is None:
                    st.srtt, st.rttvar = rtt, rtt / 2
                else:
                    st.rttvar = 0.75 * st.rttvar + 0.25 * abs(st.srtt - rtt)
                    st.srtt = 0.875 * st.srtt + 0.125 * rtt
                st.rto = min(MAX_RTO, max(MIN_RTO, st.srtt + 4 * st.rttvar))
            self.cond.notify_all()

    def _handle_reliable(self, addr, msg):
        seq = msg["seq"]
        ready = []
        send_ack = True
        with self.cond:
            rs = self.recv_state.setdefault(msg["sender_id"], _RecvState())
            if seq >= rs.expected + RECV_WINDOW:
                send_ack = False                       # too far ahead, ignore
            elif seq < rs.expected or seq in rs.buffer:
                self.stats["duplicates"] += 1          # duplicate: re-ACK only
            else:
                rs.buffer[seq] = msg
                while rs.expected in rs.buffer:
                    ready.append(rs.buffer.pop(rs.expected))
                    rs.expected += 1
        if send_ack:
            self._raw_send(p.pack(p.ACK, self.my_id, 0, seq), addr)
        for m in ready:                                # in-order delivery
            self.stats["delivered"] += 1
            self._deliver(m, addr)

    # ------------------------------------------------------------ retransmission
    def _retransmit_loop(self):
        while self.running:
            time.sleep(0.05)
            now = time.time()
            to_send = []
            failed = []
            with self.cond:
                for addr, st in list(self.send_state.items()):
                    if st.failed:                      # keep the stream alive with a slow probe
                        if st.pending and now - st.last_probe >= PROBE_INTERVAL:
                            st.last_probe = now
                            to_send.append((st.pending[min(st.pending)][0], addr))
                        continue
                    dead = False
                    for seq, e in list(st.pending.items()):
                        timeout = min(MAX_RTO, st.rto * (2 ** min(e[3], 3)))
                        if now - e[2] < timeout:
                            continue
                        if (e[3] >= self.max_retries and
                                now - st.last_heard > self.silence_timeout):
                            dead = True
                            break
                        e[3] += 1
                        e[2] = now
                        to_send.append((e[0], addr))
                        self.stats["retransmits"] += 1
                    if dead:
                        failed.append(addr)
                        st.failed = True               # pending packets are KEPT, not dropped
                        st.last_probe = now
                if failed:
                    self.cond.notify_all()
            for pkt, addr in to_send:
                self._raw_send(pkt, addr)
            for addr in failed:
                if self.on_peer_failed:
                    try:
                        self.on_peer_failed(addr)
                    except Exception as e:
                        print("[reliability] on_peer_failed error:", repr(e))

    def close(self):
        self.running = False
        with self.cond:
            self.cond.notify_all()
        try:
            self.sock.close()
        except OSError:
            pass
