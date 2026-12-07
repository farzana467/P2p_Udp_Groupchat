# 4. Demo, testing and limitations

All tests were run on Windows laptops. Single-machine tests: Python 3.12.10 (5 and 6 December 2026).
Two-PC test: PC 1 Python 3.12.10, PC 2 Python 3.13.17 (7 December 2026).

## 4.1 Automated tests

| Test file | What it checks | Result |
|---|---|---|
| `tests/test_protocol.py` | Message header and types | Passed |
| `tests/test_reliability.py` | Reliable delivery over lossy UDP, ordering, no duplicates, failure detection | Passed |
| `tests/test_discovery.py` | 4 peers find each other, crash and leave detection, rejoin | Passed |
| `tests/test_filestore.py` | Chunk placement, replication, multi-source download, crash during download, re-replication | Passed |
| `tests/test_chat_order.py` | 4 peers, 20 messages each, 10% loss: exactly once and in order | Passed |

Selected figures printed by the tests:
- Reliability: with simulated loss, 294 retransmissions and 125 duplicates seen, and the data still arrived in order without duplicates. A failed peer was detected in 3.3 s.
- Discovery: a crashed peer was detected in 2.0 s and a graceful leave in 0.1 s.
- File storage: 2 MB files split into 129 chunks, every chunk on at least 2 peers (copies min=2), no peer holding a full copy. A multi-source download took 0.44 s (4638 KB/s). With one peer crashing after 3/129 chunks, the download still completed in 2.26 s (907 KB/s, 4 retries). Re-replication restored 2 copies of every chunk, and a new peer took over 24/129 chunks.

One assert was added to `test_chat_order.py` so that it also fails if a peer receives nothing at all from another peer.

## 4.2 Demo on one laptop (4 peers on localhost)

| Check | Result |
|---|---|
| Discovery: `/peers` lists the other three | Pass |
| Group chat reaches everybody | Pass (the sender is shown as an ID number, not as a name) |
| Two 10 MB files published and listed by all peers | Pass |
| Chunk storage: no peer holds a whole file, every chunk on 2 peers | Pass. For big1.bin the peers stored 321, 317, 325, 317 of 640 chunks (total 1280 = 2 x 640); `/holders` gave min=2 max=2 |
| A peer is terminated during a download | Pass. 30 MB file, 5% packet loss: DONE in 49.78 s (617 KB/s), 4 retries. Full SHA-256 comparison was not recorded; the first characters of both hashes matched (63762862) |
| Group recovers after the peer left | **Fail with 5% loss** (one peer saw only one other peer and `/holders` showed min=0), pass without loss (min=2) |
| A new peer joins | Pass without loss: it stored 948 of 1920 chunks (an even share of 4 peers is 960). With 5% loss it stored only 134 |

A first attempt without packet loss finished the 30 MB download in 0.92 s with 0 retries, before the terminated peer was even noticed as gone, so it did not count as a test. The 5% loss run was used to make the download slow enough.

## 4.3 Test on two PCs (four peers, two on each PC)

Setup: PC 1 (192.168.18.115) ran peers A and B, PC 2 (192.168.18.69) ran peers C and D, both on the same home Wi-Fi. Ping between the PCs timed out, but the UDP application worked.

| Check | Result |
|---|---|
| All peers see each other | Pass after restarting one peer with the LAN address instead of `127.0.0.1` |
| Chat from every peer reaches all | Pass after the same fix |
| 10 MB file published and distributed | Pass: big4.bin, no peer holds all 640 chunks; final counts 447, 417, 416 (total 1280 = 2 x 640) |
| 30 MB file: peer on the other PC terminated during a download | Pass. C downloaded big5.bin while B (PC 1) was terminated: DONE in 8.59 s (3575 KB/s), 4 retries |
| File integrity | The SHA-256 of the original and the downloaded copy are identical: A7F4FBD7430B3370B72B51461674B76F57076AEDED6A1D608949EDD0230F8B48 |
| Copies after a peer leaves | The three remaining peers stored 1265 + 1302 + 1273 = 3840 = 2 x 1920 chunk copies, and `/holders` gave min=2 max=2 |
| 10 MB download time | 2.48 s (4124 KB/s) on D, 0 retries |

## 4.4 Limitations

- The two-PC test used only 2 PCs with 2 peers each, not 4 separate laptops, on one home Wi-Fi network. Every test result comes from a single run and was not repeated.
- In the main two-PC test the terminated peer was stopped late (the timeout notice appeared at about 1440/1920 chunks), so most of the file was already downloaded. The one-laptop test with packet loss stopped the peer earlier (about 200/1920 chunks).
- Part of each file is already stored on the downloading peer (for example 416 of 640 chunks for big4.bin), so measured speeds overstate real network transfer speed.
- The false timeouts seen under 5% packet loss on one laptop, and the inconsistent peer lists seen on two PCs before the clean restart, were not investigated further.
- Python versions differed between the two PCs (3.12.10 and 3.13.17); this did not cause visible problems.
