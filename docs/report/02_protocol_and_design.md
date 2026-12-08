# 2. Protocol and design

## 2.1 Architecture
The system has four layers, each using the one below it:
1. `protocol.py`: the packet header, the message types and the checksum.
2. `reliability.py`: reliable, ordered, duplicate-free delivery over UDP (class `ReliableChannel`).
3. `discovery.py`: peer discovery, membership list, heartbeats and failure detection (class `PeerManager`).
4. `filestore.py`: chunk storage, replication and multi-source download (class `FileNode`).

`demo_files.py` is the command-line application on top. There is no server: every peer runs all four layers.

## 2.2 Protocol specification
The full specification is in `docs/protocol_spec.md`: header table (19 bytes, big-endian, version field),
all ten message types, the payload formats, the reliability rules, the membership rules and the download
procedure.
[In the final report document, copy the header table and the message type table here.]

## 2.3 Flow diagrams
The diagrams are in `docs/flow_diagrams.md` (reliable delivery, join, chat, publishing, download with
failover, crash and re-replication).
[Insert the exported images from `docs/diagrams/` with a caption for each.]

## 2.4 Design choices and trade-offs
| Decision | Alternatives considered | Why we chose it | Trade-off |
|---|---|---|---|
| Per-packet selective ACK with a sliding window of 32 packets | Go-Back-N, cumulative ACK | A lost packet does not force the sender to repeat later packets; the receiver only needs a reordering buffer (256 packets) | One ACK per packet means more small packets |
| Retransmission timer from RTT estimates (SRTT + 4 x RTTVAR, Karn's rule), 0.15 s to 1 s, doubling per retry | Fixed timeout | Adapts to the network; samples from retransmitted packets are ignored, so the estimate is not corrupted | The 0.15 s minimum slows recovery on a very fast link |
| No congestion control | Slow start, AIMD | Allowed by the assignment; the target is a local network | Could overload a slow network |
| Liveness counts any traffic (heartbeat, data or ACK). Heartbeat every 1 s, a peer is removed after 5 s without any sign of life | Heartbeats only | A peer that is busy receiving our data answers with ACKs only and its heartbeats can be late; with heartbeats only it was removed by mistake in a test | A crashed peer is still noticed only after 5 s |
| Heartbeats carry the sender's member list | Membership learned only at join time | Two live peers that removed each other (for example after a false timeout) find each other again, without a server | Heartbeats are larger (about 30 bytes per listed peer) |
| A peer reported as failed keeps its stream and is probed every 5 s | Destroy the stream and require a restart | If the peer comes back (a stall or a short network loss), delivery continues with no lost or reordered messages | Up to 32 unacknowledged packets stay in memory per failed peer |
| Bootstrap peer or LAN broadcast for discovery | Central directory, multicast | No server needed; the bootstrap peer is only used for the first contact | Broadcast can be blocked on some Wi-Fi networks, so a bootstrap address is the fallback |
| 16 KB chunks | 4 KB, 64 KB | A 2 MB file gives 128 chunks: good parallelism with a small per-chunk overhead (13 packets) | Smaller chunks mean more messages, larger chunks mean less parallelism |
| Rendezvous hashing for chunk placement | Central table, round robin, consistent hashing | Every peer computes the same placement alone; when peers change, only the affected chunks move | Placement depends on each peer's view of the membership |
| 2 replicas per chunk | 1 or 3 | Survives the loss of one peer (experiment e4 shows storage against availability) | Twice the storage and upload cost |
| Per-chunk hash (first 32 hex characters of SHA-256) and a full 64-character SHA-256 of the whole file | Checksum only | Detects corrupt or wrong data from any source; short chunk hashes keep the file list small | Hashing costs CPU |
| Download picks the source with the fewest outstanding requests | Random or round robin | Spreads load across peers and avoids slow ones | Needs the CHUNK_MAP announcements |
| Keep a removed peer's chunk inventory for 60 s | Delete it at once | A false timeout does not make chunk locations vanish | Stale entries for up to a minute (they are ignored while the peer is not in the peer table) |
| Surplus chunk copies are deleted only after 2 other live peers have announced the chunk for 3 s | Delete at once | Protects against stale announcements and against losing the last copy | A short period with extra copies |
| Separate thread pools for answering other peers (4 threads) and for our own background fetches (12 threads) | One shared pool | See section 2.5 | More threads |
| 4 MB UDP socket buffers | Default buffers | With the default buffers, bursts of fragments were dropped: a 3-source download took 1.2 s instead of 0.24 s in our test | More memory |

## 2.5 Concurrency
Every peer is one process with several threads that share state.

**Threads.** The reliability layer runs a *receive thread*, which reads datagrams, processes ACKs,
acknowledges incoming packets and hands in-order messages to the application, and a *retransmission
thread*, which scans the unacknowledged packets every 50 ms. The membership layer runs one thread that sends
heartbeats once per second, checks the liveness of every peer and repeats JOIN messages. The file layer runs
4 *serve threads* (they answer chunk requests and send file lists), 12 *fetch threads* (they take over a
joining peer's share of chunks and re-create lost replicas) and one housekeeping thread (it announces the
chunk inventory, decides which chunks this peer is responsible for and deletes surplus copies). Each
download adds 8 temporary worker threads that fetch different chunks in parallel. The main thread reads the
user's commands. All background threads are daemon threads and stop when a `running` flag is cleared.

**Shared state and locks.** The send and receive state of the reliability layer (sequence numbers, pending
packets, reorder buffers) is protected by one condition variable. Senders also wait on it when the window of
32 packets is full, and every ACK wakes them. The peer table is protected by a lock in the membership layer.
The chunk inventory, manifests, pending requests and in-flight counters are protected by a lock in the file
layer. A download keeps its results under its own lock. Locks are held only for short table updates. Network
sends and callbacks to the application happen after the lock is released, which avoids deadlocks. Where two
locks are needed, they are taken in the same order (peer table first, then the reliability layer).

**The receive thread must stay short.** Acknowledgements are processed in the receive thread. If it waited for
the network, for example for a free window slot, no ACKs would be processed, the windows of both peers would
stay full, and two peers waiting for each other would deadlock. Therefore the handlers that run in the
receive thread only parse messages, update tables, signal waiting threads or put a job in a queue. Answering a
chunk request is such a job: it is queued and sent by a serve thread, because sending 13 fragments can block on
a full window. The only disk write in the receive thread is storing one 16 KB chunk that a publisher pushed.

**Two separate thread pools.** Answering requests from other peers and fetching chunks for ourselves are
handled by different pools. An earlier version used one shared queue. After a crash or a join every peer queues
dozens of fetches at once, and each fetch waits for an answer from another peer. Because those answers were
queued behind the peers' own fetches, requests timed out and re-replication did not finish in time on our
test machine. With separate pools, answering other peers is never delayed by our own background work, and
re-replication completed reliably in our tests.

**Waiting for answers.** A request registers an event under a unique request id and waits on it in steps of
0.1 s. The wait ends early if the answer arrives or if the peer is removed from the peer table. If no answer
comes within 3 s, the peer is marked as suspect for 8 s and the chunk is requested from another replica.

## 2.6 Problems found during testing
Testing with 5 peers and 5% packet loss showed that running peers were sometimes reported as left, and that
the peer lists of different peers could disagree. We did not manage to reproduce the effect with 5 separate
processes on our own test machine, but a review of the code and targeted tests exposed three defects, which we
fixed:
1. **Liveness used heartbeats only.** ACKs were ignored, so a peer that was busy receiving our data and
   answered with ACKs only was removed as soon as its heartbeats were late. Now any packet from a peer counts
   as a sign of life.
2. **Peers that had removed each other never found each other again.** Rediscovery happened only at join
   time. Heartbeats now carry the sender's member list, so peers learn about live peers they do not know yet.
3. **A failed peer was gone for good.** When the reliability layer gave up on a peer, its stream was destroyed
   and every later reliable message to it failed until restart. Now the stream is kept, probed every 5 s, and
   resumes with no loss or reordering when the peer answers again.

Two smaller findings: peer names were sometimes missing in the demo output because callbacks were attached
after the peer had started (fixed: the peer table keeps names), and a joining peer needed about a minute to take
over its share of a 30 MB file because only 4 fetches ran in parallel (now 12). Four new tests in
`tests/test_membership_under_load.py` check these cases. Three of them fail on the old code.
