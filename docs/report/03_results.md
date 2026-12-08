# 3. Results

All experiments were produced with `python tests/measure_all.py` and plotted with `python tests/make_graphs.py`.The raw data is in `results/`.

**Test setup.** [Laptop model, CPU, RAM], Python [version]. All peers run on one machine and communicate over the loopback interface. Packet loss is simulated inside the program, and the shared file is 2 MB.

## 3.1 Reliability under packet loss (g1, g2, e1_reliability_vs_loss.csv)

We sent 400 packets reliably over UDP at 0%, 5%, 10% and 20% loss. Throughput falls from 13,663.8 KB/s at 0% loss to 36.9 KB/s at 20% loss. Retransmissions grow from 0 to 724 over the same range (95 at 5% and 259 at 10%). All packets arrived in order at every loss level, so reliability is preserved at the cost of speed.

The drop happens because every lost packet or lost ACK stays unacknowledged until the retransmission timer expires, and the sender waits for that timer before resending. At 0% loss no timer ever fires, so the transfer finishes in 0.029 s. At 20% loss it takes 10.596 s.

## 3.2 Download time versus number of sources (g3, g3b, e2_download_vs_sources.csv)

The graph has three lines: no loss with no upload limit, 5% loss, and no loss with each peer's upload limited to 1000 KB/s. Values are averages over the runs.

With no limits the time is flat at about 0.45 to 0.50 s for 1 to 5 sources, because all peers share one CPU on one laptop. With a per-peer upload limit of 1000 KB/s, as in a real network, the time falls from 2.33 s (1 source) to 1.29 s (2), 0.96 s (3), 0.82 s (4) and 0.75 s (5 sources). That is about a 3.1x speedup. With 5% loss the time falls from 7.76 s (1 source) to 4.48 s (4 sources). It rises to 5.37 s at 5 sources, because one run had 2 retries.

Figure g3b shows how the chunks are spread across sources. The largest share taken from a single source falls from 100% with 1 source to about 21.6% with 5 sources, close to the ideal 20%.

## 3.3 Fault tolerance (g4, g5, e3_fault_tolerance.csv)

A source peer is killed after 25% of the chunks have arrived. The file downloaded correctly in all 3 trials (`file_ok` is True every time). The average download time is 0.66 s without a crash and 2.38 s with a crash, an extra 1.71 s. The downloader needed 3 to 4 retries to switch to another replica. The crash was detected after about 2.32 s on average, and 2 copies of every chunk were restored after about 2.53 s.

## 3.4 Replication factor (g6, e4_replication_tradeoff.csv)

With 128 chunks, replication factors 1, 2 and 3 give a storage overhead of 1.0x, 2.0x and 3.0x. After losing 1 peer, the worst-case availability is 72.7%, 100% and 100%. After losing 2 peers it is 46.9%, 78.1% and 100%. The largest share of the file held by one peer is 27.3%, 53.1% and 79.7%.

We chose a replication factor of 2. It is the smallest value that survives the loss of one peer with 100% availability. It costs 2x storage, and no peer holds the whole file (53.1% at most), as the assignment requires. A factor of 3 would also survive two failures, but it costs 3x storage, and one peer would hold 79.7% of the file.

## 3.5 Group chat (g7, e5_chat_vs_loss.csv)

We sent 600 messages (4 peers, 50 messages each to 3 others). All 600 were delivered in order with no duplicates at 0%, 10% and 20% loss. Completion time was 0.15 s, 4.18 s and 4.18 s, with 0, 362 and 828 retransmissions.

## 3.6 Discussion

Expected: throughput and completion time got worse as loss rose, while ordering and delivery stayed correct. More sources shortened the download once the upload limit was in place, and a crash during a download cost extra time but never corrupted the file.

Surprising: [your observations. Possible points: throughput dropped by about 370x between 0% and 20% loss; with no upload limit, more sources gave no speedup; the 10% and 20% chat runs took the same 4.18 s even though retransmissions more than doubled.] Socket-buffer finding: [describe it, using docs/bugfix_notes.md].

## 3.7 Conformance test

`tests/test_spec_conformance.py` contains a second, independent implementation of the packet format, written only from the protocol specification. Its 8 tests check that the header is 19 bytes, that sender_id and seq_num are big-endian, and that the independent packer produces byte-for-byte the same packets as `src/protocol.py`. They also check that each implementation accepts the other's packets, that both reject corrupted, wrong-version truncated and too-short packets, that a 1400-byte payload is accepted while 1401 bytes is refused, and that a flipped bit in the header is caught by the checksum. All 8 tests pass, so a peer built from the specification alone would interoperate with ours.