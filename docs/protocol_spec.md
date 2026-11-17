# Protocol Specification (draft v1)

P2P UDP group chat and file sharing. All integers are **big-endian (network byte order)**.
One UDP datagram = one packet = header + payload. Max payload 1400 bytes (keeps the datagram under a 1500-byte MTU).

## 1. Header (19 bytes)

| Offset | Size | Field | Meaning |
|---|---|---|---|
| 0 | 1 | version | Protocol version, currently `1`. Packets with another version are dropped. |
| 1 | 1 | msg_type | See section 2. |
| 2 | 1 | flags | Bit 0 (`0x01`) RELIABLE: receiver must ACK. Bit 1 (`0x02`) RETRANSMIT: this is a retransmission. |
| 3 | 4 | sender_id | Unsigned ID of the sending peer. |
| 7 | 4 | seq_num | Sequence number (per sender-to-destination stream, starts at 1). `0` for unreliable packets and ACKs. |
| 11 | 4 | ack_num | In an ACK packet: the `seq_num` being acknowledged. Otherwise 0. |
| 15 | 2 | payload_len | Payload length in bytes. |
| 17 | 2 | checksum | Low 16 bits of CRC-32 over header (checksum field = 0) + payload. Bad checksum -> drop. |

struct format: `"!BBBIIIHH"`.

## 2. Message types

| Value | Name | Reliable? | Purpose |
|---|---|---|---|
| 1 | JOIN | no (broadcast) / yes (unicast to bootstrap) | New peer announces itself (payload: listen port, display name). |
| 2 | JOIN_ACK | yes | Reply to JOIN: member list, file list, chunk map. |
| 3 | LEAVE | yes | Graceful departure. |
| 4 | HEARTBEAT | no | Periodic "I am alive" (every 1 s). 3 missed beats -> peer considered crashed. |
| 5 | CHAT | yes | Group or private chat message (UTF-8 text). |
| 6 | ACK | no | Acknowledges one reliable packet (`ack_num`). |
| 7 | FILE_LIST | yes | Names, sizes, chunk counts and SHA-256 hashes of shared files. |
| 8 | CHUNK_MAP | yes | Which peers store which chunks (replica locations). |
| 9 | CHUNK_REQUEST | yes | Request chunk `(file_id, chunk_index)`. |
| 10 | CHUNK_DATA | yes | Chunk contents (split into <=1400-byte fragments). |

## 3. Reliability rules (implemented in `src/reliability.py`)

1. Every packet with RELIABLE set carries a per-destination `seq_num` starting at 1.
2. The receiver answers each reliable packet (including duplicates) with an ACK whose `ack_num` = that `seq_num` (selective ACK).
3. The sender keeps unacknowledged packets and retransmits when the timer expires. RTO = SRTT + 4*RTTVAR (EWMA, Karn's rule), minimum 0.15 s, maximum 1 s, doubling per retry.
4. Send window: at most 32 unacknowledged packets per destination (configurable).
5. The receiver buffers out-of-order packets (up to 256 ahead), discards duplicates, and delivers to the application strictly in `seq_num` order per sender.
6. A peer is declared failed when 8 retries are exhausted **and** nothing at all has been heard from it for 10 s. Heartbeat timeout also marks a peer as failed.
7. No congestion control (allowed by the assignment).
8. When a peer (re)joins, both sides reset the sequence state for it.

## 4. Message sequences (to be completed as modules are built)

**Join:** new peer -> broadcast JOIN -> existing peers reply JOIN_ACK (member list, FILE_LIST, CHUNK_MAP) -> new peer takes over its share of chunks (CHUNK_REQUEST / CHUNK_DATA from replicas) -> normal HEARTBEATs.

**Chat:** sender -> CHAT (reliable) to every peer -> each peer ACKs; receiver delivers in order, ignores duplicates.

**Download:** downloader reads CHUNK_MAP -> sends CHUNK_REQUEST for different chunks to different replicas in parallel -> CHUNK_DATA fragments + ACKs -> verify chunk hash, then whole-file SHA-256. If a source fails (no data / peer declared failed), re-request that chunk from another replica.

**Leave / crash:** graceful: LEAVE broadcast. Crash: heartbeat timeout; remaining peers update the member list and re-replicate chunks that dropped below 2 copies.
