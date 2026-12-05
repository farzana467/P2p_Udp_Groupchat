# 2. Protocol and design (Farzana)

## 2.1 Architecture
Four layers, each depending on the one below:
1. `protocol.py`: packet header, message types, checksum.
2. `reliability.py`: reliable, ordered, duplicate-free delivery over UDP.
3. `discovery.py`: peer discovery, membership, heartbeats.
4. `filestore.py`: chunk storage, replication, multi-source download.
Threads: one receive thread and one retransmission thread per peer, a heartbeat thread, service
threads that answer chunk requests, and worker threads for downloads. Locks protect shared tables.

## 2.2 Protocol specification
See `docs/protocol_spec.md` (header table, message types, payload formats, sequences).
[Copy the header table and the message type table into the final report document.]

## 2.3 Flow diagrams
See `docs/flow_diagrams.md`. [Export the 6 diagrams as images and insert them with a caption each.]

## 2.4 Design choices and trade-offs
| Decision | Alternatives considered | Why we chose it | Trade-off |
|---|---|---|---|
| Per-packet selective ACK with a sliding window | Go-Back-N, cumulative ACK | A lost packet does not force resending later packets; simple receiver reordering buffer | One ACK per packet means more small packets |
| RTT-based retransmission timer with Karn's rule and back-off | Fixed timeout | Adapts to the network; avoids wrong RTT samples from retransmissions | A minimum timer of 0.15 s slows recovery on very fast links |
| No congestion control | Slow start / AIMD | Allowed by the assignment; the target is a LAN | Could overload a slow network |
| Heartbeat every 1 s, timeout 5 s | Failure detection by ACK timeouts only | Detects idle crashed peers, not only peers we are sending to | Detection takes up to 5 s; heavy loss can cause false removal |
| Bootstrap peer or LAN broadcast for discovery | Central directory, multicast | No server needed; bootstrap only for first contact | Broadcast can be blocked on some Wi-Fi |
| 16 KB chunks | 4 KB, 64 KB | 2 MB file gives about 128 chunks: good parallelism with small per-chunk overhead (12 packets) | Smaller chunks give more messages, larger chunks give less parallelism |
| Rendezvous hashing for chunk placement | Central table, round-robin, consistent hashing | Every peer computes the same placement alone; when peers change only the affected chunks move | Placement depends on each peer's view of the membership |
| 2 replicas per chunk | 1 or 3 | Survives one peer failure; see experiment e4 for storage versus availability | 2x storage and upload cost |
| Per-chunk and whole-file SHA-256 | Checksum only | Detects corrupt or wrong data from any source | Hashing costs CPU |
| Download picks the source with the fewest outstanding requests | Random or round-robin | Spreads load across peers and avoids slow ones | Needs the CHUNK_MAP announcements |
| Chunk requests and re-replication use separate thread pools | One shared pool | A shared pool made peers wait for each other (we observed this in testing) | More threads |
| Larger UDP socket buffers (4 MB) | Default buffers | Default buffers dropped bursts of fragments (3-source download was 4 times slower) | Uses more memory |

## 2.5 Concurrency
[Explain in 1 paragraph: receive thread must never block, so work is handed to other threads;
locks on the peer table, send state and chunk inventory.]
