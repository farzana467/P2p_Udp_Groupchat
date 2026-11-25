# Flow diagrams

These are Mermaid diagrams. GitHub renders them automatically. For the report, paste each
block into https://mermaid.live and export it as PNG/SVG.

## 1. Reliable delivery over UDP (selective repeat, no congestion control)

```mermaid
sequenceDiagram
    participant S as Sender
    participant N as Network (UDP)
    participant R as Receiver
    S->>N: DATA seq=1 (RELIABLE)
    N->>R: DATA seq=1
    R-->>S: ACK ack=1
    S->>N: DATA seq=2
    N--xR: lost
    S->>N: DATA seq=3
    N->>R: DATA seq=3
    Note over R: buffer seq=3 (out of order)
    R-->>S: ACK ack=3
    Note over S: timer for seq=2 expires
    S->>N: DATA seq=2 (retransmit)
    N->>R: DATA seq=2
    R-->>S: ACK ack=2
    Note over R: deliver 2, 3 to application in order
    S->>N: DATA seq=3 (spurious retransmit)
    N->>R: DATA seq=3
    Note over R: duplicate: discard, but ACK again
    R-->>S: ACK ack=3
```

## 2. Peer joining (discovery, membership, taking over chunks)

```mermaid
sequenceDiagram
    participant X as New peer X
    participant A as Existing peer A (bootstrap)
    participant B as Existing peer B
    X->>A: JOIN (name, session) [unreliable, repeated until answered]
    Note over A: add X to peer table
    A->>X: JOIN_ACK (member list) [reliable]
    A->>X: FILE_LIST (manifests) [reliable]
    X->>B: JOIN (learned from member list)
    B->>X: JOIN_ACK
    B->>X: FILE_LIST
    loop every heartbeat interval
        X->>A: HEARTBEAT
        X->>B: HEARTBEAT
    end
    A->>X: CHUNK_MAP (which chunks A stores)
    B->>X: CHUNK_MAP
    Note over X: after a short grace period X computes its share<br/>(rendezvous hashing) and fetches missing chunks
    X->>A: CHUNK_REQUEST (file, chunk)
    A->>X: CHUNK_DATA (fragments)
```

## 3. Group chat

```mermaid
flowchart LR
    U[User types a message] --> P[PeerManager.broadcast_reliable]
    P --> L{For each known peer}
    L --> S1[Reliable send: seq per destination]
    S1 --> A[ACK received?]
    A -- no, timeout --> S1
    A -- yes --> D[Done]
    S1 -. network .-> R[Receiver: reorder buffer]
    R --> Q[Drop duplicates, deliver in order per sender]
    Q --> UI[Show message]
```

## 4. Publishing a file (chunking and replica placement)

```mermaid
flowchart TD
    F[File >= 2 MB] --> M[Split into 16 KB chunks, SHA-256 per chunk and for whole file]
    M --> MF[Manifest: id, name, size, chunk hashes]
    MF --> BC[Send FILE_LIST to all peers]
    M --> PL[For each chunk: pick 2 peers with highest hash score of file id, chunk index, peer id]
    PL --> ST{Target is me?}
    ST -- yes --> LS[Store chunk on local disk]
    ST -- no --> PS[Send CHUNK_DATA op=store]
    PS --> VR[Receiver verifies hash, then stores]
    LS --> INV[Announce holdings with CHUNK_MAP]
    VR --> INV
```

## 5. Multi-source download with failover

```mermaid
flowchart TD
    S[download file] --> Q[Queue of missing chunk indexes]
    Q --> W[8 worker threads]
    W --> L{Chunk stored locally?}
    L -- yes --> OK
    L -- no --> C[Candidate peers = holders from CHUNK_MAP, minus suspect peers]
    C --> P[Pick candidate with fewest outstanding requests]
    P --> RQ[Send CHUNK_REQUEST, wait up to 3 s]
    RQ --> V{Data arrived and hash matches manifest?}
    V -- yes --> OK[Store chunk in memory, count source]
    V -- no, timeout / peer left / bad hash --> SUS[Mark peer suspect, exclude for this chunk]
    SUS --> RE[Put chunk back in queue]
    RE --> W
    OK --> D{All chunks done?}
    D -- no --> W
    D -- yes --> H[Verify whole-file SHA-256]
    H --> WR[Write file]
```

## 6. Peer crash and re-replication

```mermaid
sequenceDiagram
    participant P1 as Peer 1
    participant P2 as Peer 2 (crashes)
    participant P3 as Peer 3
    participant P4 as Peer 4 (downloading)
    P4->>P2: CHUNK_REQUEST
    Note over P2: crashes (no LEAVE sent)
    Note over P4: request times out, P2 marked suspect
    P4->>P3: CHUNK_REQUEST (other replica)
    P3->>P4: CHUNK_DATA, download completes
    Note over P1,P4: heartbeats from P2 stop, timeout reached, P2 removed
    Note over P1,P4: placement recomputed without P2, responsible peers that lack a chunk fetch it from a surviving replica (2 copies restored)
```
