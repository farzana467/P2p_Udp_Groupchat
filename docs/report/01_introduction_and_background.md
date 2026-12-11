# 1. Introduction and background

## 1.1 Problem
Chat and file-sharing tools are usually built on TCP and a central server. This is simple to build but the server is a single point of failure: if it goes down, every user loses access to chat and files at once. It is also a bottleneck, because all traffic and all stored data pass through one machine, so its bandwidth, CPU and disk limit the whole group, and the cost grows with every user added. Peer-to-peer (P2P) systems remove this dependency by letting every participant act as both client and server and by spreading data across many machines.

## 1.2 Our solution
We built a serverless P2P group communication system on top of UDP. Every participant is both client and server, and there is no central server or central storage. Because UDP gives no reliability, we also had to build the reliability that TCP normally provides. The system provides:

1. **Discovery and membership:** peers find each other without a central server, keep a list of
   active peers, and detect when a peer joins, leaves or crashes.
2. **Group chat:** any peer can message the whole group, and messages from one sender arrive in
   order and without duplicates, even when packets are lost.
3. **Reliable transfer over UDP:** sequence numbers, acknowledgements and retransmission give
   TCP-like reliability, without congestion control.
4. **Distributed file storage:** each shared file is split into chunks stored across different
   peers, with every chunk kept on 2 peers, so no single peer holds a whole file and one peer
   leaving causes no data loss.
5. **File availability when joining:** a new peer receives the list of shared files and chunk
   locations, and takes over its share of chunk storage.
6. **Multi-source download:** a peer downloads a file by fetching different chunks from several
   peers in parallel and checking the file's integrity.
7. **Fault tolerance:** if a source peer leaves or crashes during a download, the downloader
   switches to another replica and still completes the file.

## 1.3 Background

**UDP versus TCP.** UDP (RFC 768) is a minimal transport protocol. It sends independent datagrams and adds only ports and an optional checksum. It does not guarantee that a datagram arrives, that datagrams arrive in order, or that a datagram is not delivered twice. TCP (RFC 793, now updated by RFC 9293) adds all of these on top of IP. We chose UDP because it gives us full control of the packet format and lets one socket talk to many peers without per-connection setup. The cost is that reliability, ordering and duplicate protection have to be implemented in our own protocol.

**How TCP achieves reliability.** TCP numbers the data it sends (sequence numbers), and the receiver confirms what it has received with acknowledgements (ACKs). The sender keeps a copy of unconfirmed data and starts a retransmission timer. If no ACK arrives before the timer expires, it sends the data again. The timer value is based on a smoothed measurement of the round-trip time (RTT), as specified in RFC 6298. Karn and Partridge's algorithm adds that RTT samples must not be taken from retransmitted segments, because it is unclear which transmission an ACK belongs to. A sliding window lets the sender have several unacknowledged segments in flight at once, which keeps the link busy instead of waiting for each ACK. The receiver uses sequence numbers to drop duplicates and to put segments back in order. Our protocol uses the same building blocks (sequence numbers, ACKs, retransmission timers) at the application layer. We left out congestion control, as the assignment allows.

**How BitTorrent distributes data.** BitTorrent (BEP 3) splits a file into fixed-size pieces and records a cryptographic hash of each piece in a metadata file. A downloader gets pieces from many peers at the same time, and a peer can start uploading the pieces it already has before the whole file arrives. Each piece is checked against its hash when it arrives, so a damaged or malicious piece is detected and fetched again from another peer. This is the model for our chunking, multi-source download and per-chunk integrity check.

**How P2P systems find data.** Without a central index, peers need a rule that tells them where a piece of data lives. Distributed hash tables such as Chord (Stoica et al., 2001) hash both peers and keys onto the same space, so any peer can compute which peer is responsible for a key Rendezvous (highest-random-weight) hashing (Thaler and Ravishankar, 1996) gives every peer the same scoring rule, so all peers independently agree on which peers should hold a chunk, and only a small part of the assignment changes when a peer joins or leaves. These ideas are the basis for deciding which peers store which chunks and for re-assigning chunks when membership changes.

## 1.4 Overview of this report
Section 2 describes the protocol specification and the design of each subsystem. Section 3 presents the measured results with graphs. Section 4 covers the demo, testing and limitations Section 5 lists the references, and Section 6 states each member's contribution.