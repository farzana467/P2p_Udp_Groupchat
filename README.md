# P2P UDP Group Chat and File Sharing

EC330 Computer Networks, Project. A serverless, UDP-based group communication system with
reliable chat, distributed chunked file storage and multi-source download.

## Team
| Member | GitHub | Main responsibility |
|---|---|---|
| Farzana Asghar | farzana467 | Code (protocol, reliability, discovery, file storage), protocol spec, design section of the report |
| Aafia (add surname) | aafiaattique | Report: introduction and background, results and graph analysis, references |
| Eesha Amir | Eesha-Amir | Testing on real laptops, testing and limitations section of the report |
| Umna Ramzan | (add GitHub username) | Live demo and rehearsal log, private message command, storage checker |

## Features
- Peer discovery (bootstrap peer or LAN broadcast), membership list, heartbeats with membership gossip, crash and leave detection
- Reliable, in-order, duplicate-free messaging over UDP (sequence numbers, ACKs, retransmission, sliding window, RTT-based timers)
- Group chat from any peer to all peers, private messages with `/pm`
- Files split into 16 KB chunks, every chunk stored on 2 peers (rendezvous hashing), no peer holds a whole file
- New peers receive the file list and take over their share of chunks
- Multi-source parallel download with per-chunk and whole-file SHA-256 verification
- Failover when a source peer crashes mid-download; automatic re-replication of lost chunks

## Requirements
Python 3.9 or newer. No packages are needed to run. `pip install matplotlib` only for the graphs.

## Project layout
```
src/protocol.py       header format, message types, pack/unpack, checksum
src/reliability.py    reliable delivery over UDP (ReliableChannel)
src/discovery.py      peer discovery, membership, heartbeats (PeerManager)
src/filestore.py      chunk storage, replication, multi-source download (FileNode)
src/demo_files.py     chat + file sharing demo (main demo)
src/demo_discovery.py chat + membership demo
src/udp_basic.py      first UDP test
tests/                automated tests, measure_all.py, make_graphs.py
tools/                diagnose_peer.py (why was a peer removed?)
docs/                 protocol spec, flow diagrams, demo script, bug fix notes, report parts
results/              measurement CSV files and graphs
```

## Run the main demo (4 terminals on one computer)
```
python src/demo_files.py 5001 --name Ali
python src/demo_files.py 5002 --name Sara --bootstrap 127.0.0.1:5001
python src/demo_files.py 5003 --name Omar --bootstrap 127.0.0.1:5001
python src/demo_files.py 5004 --name Hina --bootstrap 127.0.0.1:5002
```
Commands inside a peer: `/gen big1.bin 10` (make a 10 MB test file), `/publish sample_files/big1.bin`,
`/files`, `/stored`, `/holders big1.bin`, `/download big1.bin`, `/peers`, `/pm <name> <text>`
(private message), `/leave`, `/quit` (abrupt stop = crash). Any other text is sent as a chat message.
Options: `--loss 0.1` (simulate 10% packet loss), `--lan` (broadcast JOIN on the LAN).

On separate laptops: run `python src/demo_files.py 5000 --name <name> --lan` on each, or give
`--bootstrap <IP of another laptop>:5000` if broadcast is blocked. See `docs/real_laptop_test.md`.

## Tests
```
python tests/test_protocol.py
python tests/test_reliability.py
python tests/test_discovery.py
python tests/test_filestore.py
python tests/test_membership_under_load.py
```
(`tests/test_chat_order.py` is added by Eesha.) If a peer is wrongly reported as left, run the demo through
`python tools/diagnose_peer.py <port> ...` (same arguments as `demo_files.py`); it prints why.

## Measurements and graphs
```
pip install matplotlib
python tests/measure_all.py
python tests/make_graphs.py
```
Results are written to `results/`.

## Documentation
- `docs/protocol_spec.md` protocol specification
- `docs/flow_diagrams.md` flow diagrams (Mermaid)
- `docs/demo_script.md` live demo steps
- `docs/bugfix_notes.md` bugs found with 5 peers and 5% loss, and the fixes
- `docs/report/` report sections

## Status
- [x] Protocol header and message types
- [x] Reliability layer
- [x] Peer discovery and membership
- [x] Group chat
- [x] Chunked distributed storage with 2 replicas
- [x] File availability on join
- [x] Multi-source download with integrity check
- [x] Fault tolerance and re-replication
- [x] Measurements and graphs
- [ ] Final report (in progress)
- [ ] Live demo rehearsal on real laptops
