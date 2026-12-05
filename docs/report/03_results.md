# 3. Results (Aafia)

How to produce the data: `python tests/measure_all.py` then `python tests/make_graphs.py`
(already done; files are in `results/`). Use YOUR numbers from the CSV files. For every graph write:
what was measured, what the graph shows (with 2-3 concrete numbers), and why.

State the test setup once: [your laptop model, CPU, RAM, Python version, all peers on one machine
over the loopback interface, loss simulated inside the program, file size 2 MB].

## 3.1 Reliability under packet loss (g1, g2, file e1_reliability_vs_loss.csv)
Figure: throughput versus loss. At 0% loss throughput is [..] KB/s, at 20% loss [..] KB/s.
All packets arrived in order (column all_delivered_in_order). Retransmissions grow from [..] to [..].
Explanation: [each lost packet or ACK waits for the retransmission timer].

## 3.2 Download time versus number of sources (g3, g3b, file e2_download_vs_sources.csv)
[Describe the 3 lines: no loss, 5% loss, upload limited to 1000 KB/s per peer.]
Important: with no limits all peers share one CPU on one laptop, so the time is flat. With a per-peer
upload limit (as in a real network) the time falls from [..] s (1 source) to [..] s (5 sources).
Figure g3b shows that the chunks are spread across sources.

## 3.3 Fault tolerance (g4, g5, file e3_fault_tolerance.csv)
A source peer is killed after 25% of the chunks arrived. The file still downloaded correctly in every
trial. Time without crash [..] s, with crash [..] s. The crash was detected after [..] s and 2 copies
of every chunk were restored after [..] s.

## 3.4 Replication factor (g6, file e4_replication_tradeoff.csv)
Replication 1, 2, 3: storage overhead [..]x, [..]x, [..]x. After losing 1 peer, worst-case
availability is [..]%, [..]%, [..]%. We chose 2 because [..].

## 3.5 Group chat (g7, file e5_chat_vs_loss.csv)
600 messages (4 peers, 50 messages each to 3 others). All delivered in order with no duplicates at
0%, 10% and 20% loss. Completion time [..] s, [..] s, [..] s.

## 3.6 Discussion
[Which results were expected, which surprised you? Mention the socket-buffer finding.]
