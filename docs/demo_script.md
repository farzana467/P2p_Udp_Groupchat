# Live demo script (about 6 minutes)

Goal: show chat, discovery, chunked storage with 2 replicas, multi-source download, and a peer
crash during a download. Practice at least 3 times. Use 4 terminals (or 4 laptops).

## Setup (before the demo)
- Close other programs. Open 4 terminals in the project folder, label them Ali, Sara, Omar, Hina.
- Delete old data: remove folders `storage_*`, `sample_files`, `downloaded_*`.
- Optional: add `--loss 0.05` to every command to make the download slower and the failover visible.

## Step 1: Start the peers (1 min)
```
python src/demo_files.py 5001 --name Ali
python src/demo_files.py 5002 --name Sara --bootstrap 127.0.0.1:5001
python src/demo_files.py 5003 --name Omar --bootstrap 127.0.0.1:5001
python src/demo_files.py 5004 --name Hina --bootstrap 127.0.0.1:5002
```
Say: no central server; Hina only knew Sara, yet discovers everyone. Type `/peers` in Hina.
Expected: Ali, Sara, Omar listed.

## Step 2: Group chat (30 s)
In Ali type `hello everyone`. All others print it. Say: reliable, in order, no duplicates.

## Step 3: Share two files of at least 2 MB (1 min)
In Ali:
```
/gen big1.bin 10
/publish sample_files/big1.bin
/gen big2.bin 10
/publish sample_files/big2.bin
```
Wait 5 seconds. In every peer type `/files` (both files listed) and `/stored`
(each peer stores only part of each file, never all chunks). In Hina: `/holders big1.bin`
(min copies per chunk is 2).

## Step 4: Multi-source download with a crash (2 min)
In Hina type `/download big1.bin`. While it is running, in Sara type `/quit` (abrupt stop = crash).
Expected: Hina prints progress, then `DONE ... sources(chunks): {...} retries: N`.
Say: chunks came from several peers in parallel; Sara crashed; Hina switched to other replicas
(retries > 0 shows the failover) and the SHA-256 check passed.
If the download finishes before you can crash a peer: use a bigger file (`/gen big3.bin 30`) or
start the peers with `--loss 0.05`.

## Step 5: Recovery (1 min)
Wait 10 seconds. In Omar: `/peers` (Sara is gone, detected by missing heartbeats) and
`/holders big2.bin` (copies per chunk back to 2: re-replication).
Say: a new peer joining also receives the file list and takes over its share. Optional: start a
5th peer `python src/demo_files.py 5005 --name Zara --bootstrap 127.0.0.1:5001`, then `/stored`.

## If something goes wrong
- Peer not found: check the bootstrap port, restart that peer.
- A command prints `error:`: read the message, retry once, continue with the next step.
- Keep a screen recording of a good rehearsal as a backup.

## Who does what in the demo
Assign: one person types commands, one explains, one watches the other terminals.
