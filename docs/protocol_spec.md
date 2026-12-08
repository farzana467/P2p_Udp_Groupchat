# Protocol Specification, version 1 (revision 2)

Transport: UDP. One datagram carries one packet (header + payload). Integers are big-endian
(network byte order). Maximum payload 1400 bytes so a datagram stays below a 1500-byte MTU.

Revision 2 changes (no header change): HEARTBEAT carries the sender's member list (section 2 and 4);
a peer reported as failed keeps its stream and is probed (section 3, rule 6); liveness counts any
packet (section 4).

## 1. Header (19 bytes, struct format `!BBBIIIHH`)
| Offset | Size | Field | Description |
|---|---|---|---|
| 0 | 1 | version | Protocol version, `1`. Other versions are dropped. |
| 1 | 1 | msg_type | See section 2. |
| 2 | 1 | flags | `0x01` RELIABLE (receiver must ACK). `0x02` RETRANSMIT (reserved). |
| 3 | 4 | sender_id | Unsigned 32-bit peer id (random 31-bit number by default). |
| 7 | 4 | seq_num | Sequence number of a reliable packet, per sender-to-destination stream, starts at 1. 0 for unreliable packets and ACKs. |
| 11 | 4 | ack_num | In an ACK: the seq_num being acknowledged. Otherwise 0. |
| 15 | 2 | payload_len | Payload length in bytes. |
| 17 | 2 | checksum | Low 16 bits of CRC-32 over header (checksum field set to 0) plus payload. Packets that fail are dropped. |

## 2. Message types
| Value | Name | Reliable | Payload |
|---|---|---|---|
| 1 | JOIN | no | JSON `{"name": str, "session": int}` |
| 2 | JOIN_ACK | yes | JSON `{"name", "session", "members": [{"id","name","host","port"}]}` |
| 3 | LEAVE | no (sent 3 times) | empty |
| 4 | HEARTBEAT | no | empty, or JSON `{"m": [[id, host, port], ...]}` (sender's member list, at most 30 entries) |
| 5 | CHAT | yes | UTF-8 text (a private message is a CHAT sent to one peer, text starts with `[private] `) |
| 6 | ACK | no | empty (ack_num holds the acknowledged seq_num) |
| 7 | FILE_LIST | yes | blob: JSON `{"files": [manifest, ...]}` |
| 8 | CHUNK_MAP | yes | blob: JSON `{"inv": {file_id: [chunk_index, ...]}}` |
| 9 | CHUNK_REQUEST | yes | JSON `{"f": file_id, "c": chunk_index, "r": request_id}` |
| 10 | CHUNK_DATA | yes | blob: JSON header, newline byte, raw chunk bytes |

The session number is random per program run. If a known peer id appears with a new session
(the peer restarted), both sides reset sequence state for it.

### 2.1 Blob fragmentation (FILE_LIST, CHUNK_MAP, CHUNK_DATA)
Contents larger than one packet are split. Each fragment payload is:
`msg_id (4 bytes) | frag_index (2 bytes) | frag_count (2 bytes) | up to 1392 data bytes`.
Fragments travel as reliable packets, so they arrive in order. The receiver reassembles by
(sender_id, msg_id).

### 2.2 Manifest (inside FILE_LIST)
`{"fid": first 16 hex of whole-file SHA-256, "name", "size", "chunk_size": 16384, "n": chunk count,
"sha256": whole-file hash, "chunks": [first 32 hex of SHA-256 of each chunk]}`

### 2.3 CHUNK_DATA header
`{"op": "store" | "data", "f": file_id, "c": chunk_index, "h": chunk hash, "r": request_id, "ok": bool}`
`op = store`: publisher pushes a chunk to a replica holder. `op = data`: reply to a CHUNK_REQUEST
(`ok = false`, empty data, if the chunk is not stored there).

## 3. Reliability rules (ReliableChannel)
1. Reliable packets carry RELIABLE and a per-destination seq_num starting at 1.
2. The receiver ACKs every reliable packet, including duplicates (selective ACK).
3. Retransmission timer per packet: RTO = SRTT + 4 x RTTVAR (EWMA, Karn's rule: no samples from
   retransmitted packets), minimum 0.15 s, maximum 1 s, initial 0.4 s, doubling per retry.
4. Sliding send window: 32 unacknowledged packets per destination.
5. The receiver buffers out-of-order packets (up to 256 ahead), drops duplicates, and delivers to
   the application in seq_num order per sender.
6. A peer is reported as failed when 8 retries are used up and nothing at all was heard from it for
   10 s. Its stream is NOT destroyed: unacknowledged packets are kept and the lowest one is probed
   every 5 s. When any packet from that peer arrives again, retransmission resumes at once and
   ordering and exactly-once delivery continue without a reset. While the peer is failed and the
   window is full, sending fails immediately.
7. No congestion control (not required).
8. UDP socket send and receive buffers are set to 4 MB so bursts of fragments are not dropped by the OS.

## 4. Membership
- JOIN is sent to bootstrap addresses and/or LAN broadcast, repeated every heartbeat interval until
  some peer answers. The answer (JOIN_ACK) contains the member list; the new peer then sends JOIN
  to every member it did not know. The bootstrap peer is not needed after joining.
- HEARTBEAT every 1 s to every known peer, carrying the sender's member list. A peer that learns of
  a member it does not know sends it a JOIN (repeated up to 10 times). This repairs views that drifted
  apart, for example after false timeouts.
- Liveness: a peer is removed (reason "timeout") when the newest sign of life of ANY kind (heartbeat,
  data or ACK) is older than 5 s. A heartbeat from an unknown sender is answered with a JOIN.
- LEAVE is sent 3 times for a graceful departure. A removed peer's name is remembered.

## 5. File storage
- File split into 16 KB chunks. Each chunk is stored on 2 peers: the 2 peers with the highest
  SHA-256("file_id:chunk_index:peer_id") score (rendezvous hashing). Every peer computes this alone.
- publish: send FILE_LIST to all peers, then CHUNK_DATA (op=store) for every chunk to its 2 holders.
- Each peer announces held chunks with CHUNK_MAP when they change and at least every 5 s. The
  announcement of a removed peer is kept for 60 s but counted only while that peer is in the peer
  table, so a false timeout does not make chunk locations disappear.
- Join: existing peers send FILE_LIST to the newcomer; after 3 s the newcomer fetches the chunks it is
  responsible for (CHUNK_REQUEST / CHUNK_DATA, 12 fetches in parallel). Peer leave/crash: placement is
  recomputed from the remaining peers, so missing replicas are fetched again (re-replication).
- A peer deletes a chunk it is not responsible for only after 2 other live peers announced it for 3 s.

## 6. Download
1. Queue all chunk indexes. 8 worker threads take indexes from the queue.
2. Locally stored chunks are read from disk. Otherwise pick, among peers announcing the chunk
   (excluding suspects), the one with the fewest outstanding requests, send CHUNK_REQUEST.
3. Wait up to 3 s for CHUNK_DATA. Verify the chunk hash. On timeout, error, bad hash or peer
   removal, mark the peer suspect (8 s) and put the chunk back in the queue (another replica is tried).
4. When all chunks are present, verify the whole-file SHA-256 and write the file.

## 7. Message sequences
See `docs/flow_diagrams.md` for diagrams of join, chat, publish, download with failover, and
crash with re-replication.
