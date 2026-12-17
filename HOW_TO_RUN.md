# How to Run the Project

P2P UDP group chat and file sharing (EC330 Computer Networks). No central server: every peer is both client and server.

## Requirements
- Python 3.9 or newer (check with `python --version`). No extra packages are needed to run the project.
- `pip install matplotlib` is needed only to draw the measurement graphs.
- Windows: if the Firewall asks about Python, click **Allow** (private networks).

## 1. Get the code
```
git clone https://github.com/farzana467/P2p_Udp_Groupchat.git
cd P2p_Udp_Groupchat
```
If you already have the folder, run `git pull`.

## 2. Run the automated tests
```
python tests/test_protocol.py
python tests/test_spec_conformance.py
python tests/test_reliability.py
python tests/test_discovery.py
python tests/test_chat_order.py
python tests/test_membership_under_load.py
python tests/test_filestore.py
```
Each test file ends with a line saying that it passed. `test_filestore.py` takes 1 to 2 minutes.

## 3. Run the demo with 4 peers on one computer
Open 4 terminals in the project folder. Delete old demo data first (`storage_*`, `sample_files`, `downloaded_*`). Then run one command per terminal:
```
python src/demo_files.py 5001 --name Ali
python src/demo_files.py 5002 --name Sara --bootstrap 127.0.0.1:5001
python src/demo_files.py 5003 --name Omar --bootstrap 127.0.0.1:5001
python src/demo_files.py 5004 --name Hina --bootstrap 127.0.0.1:5002
```
Options: `--loss 0.05` simulates 5% packet loss (put it on every peer), and `--lan` finds peers by LAN broadcast.

### Commands inside a peer
| Command | What it does |
|---|---|
| `/peers` | Lists the peers this peer knows |
| `/gen big1.bin 10` | Creates a 10 MB test file in `sample_files/` |
| `/publish sample_files/big1.bin` | Splits the file into 16 KB chunks and stores each chunk on 2 peers |
| `/files` | Lists the shared files |
| `/stored` | Shows how many chunks this peer stores |
| `/holders big1.bin` | Shows how many copies each chunk has (`min=2` is expected) |
| `/download big1.bin` | Downloads the file from several peers in parallel and checks SHA-256 |
| `/pm <name> <text>` | Sends a private message |
| `/leave` | Leaves the group gracefully |
| `/quit` | Stops abruptly (acts like a crash) |
| any other text | Sent to the whole group as a chat message |

## 4. Demo walkthrough
1. In Hina type `/peers`. It lists everyone, although it only knew Sara.
2. In Ali type `hello`. All peers print it.
3. In Ali: `/gen big1.bin 10`, `/publish sample_files/big1.bin`, then the same for `big2.bin`.
4. Wait 5 to 10 seconds. Type `/stored` in each peer (no peer holds a whole file) and `/holders big1.bin` in Hina (min=2).
5. In Hina type `/download big1.bin`. While it runs, type `/quit` in Sara. The download still finishes (`DONE ... retries: N`).
6. Wait 10 seconds. In Omar type `/peers` (Sara is gone) and `/holders big2.bin` (copies are back to 2).
7. Optional: start a 5th peer, `python src/demo_files.py 5005 --name Zara --bootstrap 127.0.0.1:5001`, and type `/stored` after about a minute.

If the download ends before you can crash a peer, use a bigger file (`/gen big3.bin 30`) or start the peers with `--loss 0.05`.

## 5. Run on several computers
Connect all computers to the same Wi-Fi and find each IPv4 address with `ipconfig`. Always use the real LAN address, never `127.0.0.1`:
```
Computer A: python src/demo_files.py 5000 --name A
Computer B: python src/demo_files.py 5000 --name B --bootstrap <IP of A>:5000
Computer C: python src/demo_files.py 5000 --name C --bootstrap <IP of A>:5000
```
If broadcast is allowed on the network, `--lan` can replace `--bootstrap`.

## 6. Measurements and graphs
```
pip install matplotlib
python tests/measure_all.py
python tests/make_graphs.py
```
Results are written to the `results/` folder (CSV files and PNG graphs). The full run takes 5 to 8 minutes.

## 7. Troubleshooting
| Problem | Fix |
|---|---|
| A peer does not see the others | Check the bootstrap address and port, then restart that peer. |
| Peers on another computer are not visible | Use the LAN IP in `--bootstrap`, not `127.0.0.1`. Allow Python in the Firewall. |
| `/download` says unknown file | Wait 5 seconds for the file list to arrive, then retry. |
| `/publish` says the file is in use | Use a new file name. |
| Port already in use | An old peer is still running. Close all terminals and start again. |
| `ModuleNotFoundError: matplotlib` | Run `python -m pip install matplotlib`. |

## 8. Project layout
```
src/protocol.py        packet header, message types, pack/unpack
src/reliability.py     reliable delivery over UDP
src/discovery.py       peer discovery, membership, heartbeats
src/filestore.py       chunk storage, replication, multi-source download
src/demo_files.py      main demo (chat + file sharing)
tests/                 automated tests, measure_all.py, make_graphs.py
docs/                  protocol specification, flow diagrams, report parts
results/               measurement CSV files and graphs
```
