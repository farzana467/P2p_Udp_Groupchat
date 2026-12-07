# Test on real laptops (Eesha)

Goal: check that everything also works across separate computers, not only on localhost.

## Setup used (7 December 2026)
- 2 PCs on the same home Wi-Fi (no phone hotspot), 2 peers on each PC, so 4 peers in total.
- PC 1: Windows, Python 3.12.10, IPv4 192.168.18.115, peers A (port 5000) and B (port 5001).
- PC 2: Windows, Python 3.13.17, IPv4 192.168.18.69, peers C (port 5000) and D (port 5001).
- Ping between the PCs got no reply (100% loss), but the UDP application worked, so ping is blocked
  by Windows and does not prove the network is blocked.

## Preparation
1. Connect all laptops to the same Wi-Fi (a phone hotspot is best; university Wi-Fi often blocks
   device-to-device traffic).
2. On each laptop: open PowerShell, run `ipconfig`, write down the IPv4 address.
3. Windows Firewall: when Python asks for network access, click **Allow** (private networks).
   If there was no popup: Windows Security > Firewall > Allow an app > allow Python.
4. Each laptop has the latest code: `git pull`.

## Run (laptop A is the first peer)
A: `python src/demo_files.py 5000 --name A`
B: `python src/demo_files.py 5000 --name B --bootstrap <IP of A>:5000`
C: `python src/demo_files.py 5000 --name C --bootstrap <IP of A>:5000`
D: `python src/demo_files.py 5000 --name D --bootstrap <IP of B>:5000`
Alternative without IPs (only if the network allows broadcast): add `--lan` and no `--bootstrap`.
Always use the real LAN address in `--bootstrap`, never `127.0.0.1`, even for a second peer on the
same PC (see problem 1 below).

## Checklist (results)
| Test | Result (OK/Fail) | Notes |
|---|---|---|
| Every laptop sees all others with `/peers` | OK after restart | First attempt failed: B was started with `--bootstrap 127.0.0.1:5000`, so B saw only A and C and D did not list B. After restarting B with `192.168.18.115:5000`, all four listed the other three. |
| Chat from each laptop reaches all | OK after restart | First attempt: B's message reached only A. After the restart, all peers received each other's messages. |
| `/publish` of a 10 MB file from A | OK | big4.bin, 640 chunks, listed by all four peers. Publishing big1.bin gave a "file in use" PermissionError; a new file name worked. |
| `/stored` shows each laptop holds only part of the file | OK | big4.bin: 385, 373, 309, 527 of 640 (first run); 447, 417, 416 of 640 (three peers, final run). big5.bin: 1265, 1302, 1273 of 1920. No peer holds a whole file. |
| `/download` on D works, compare file size with the original | OK | big4.bin downloaded completely (640/640 chunks). For big5.bin (30 MB) the SHA-256 of the original on PC 1 and the copy on PC 2 is identical: A7F4FBD7430B3370B72B51461674B76F57076AEDED6A1D608949EDD0230F8B48 |
| Close laptop B's program during a download, download still finishes | OK | big5.bin (30 MB, 1920 chunks): C downloaded while B (on the other PC) was terminated with Ctrl+C. DONE in 8.59 s, 4 retries. B was stopped late (the timeout notice appeared at about 1440/1920). |
| `/holders` shows 2 copies again after 10 s | OK | `min=2 max=2`, B no longer listed. The three remaining peers hold 3840 chunk copies of big5.bin = 2 x 1920. |
| Time of the 10 MB download (seconds) | 2.48 s | big4.bin on D, 4124 KB/s, 0 retries. D already stored 416 of 640 chunks, so about 224 chunks came over the network. |

## Problems and fixes
1. **Peer started with `127.0.0.1` as bootstrap.** B (same PC as A) joined A through `127.0.0.1`. A then
   knew B as `127.0.0.1:5001`, and for C and D on the other PC that address points to their own PC.
   B reached only A. Fix: restart B with `--bootstrap 192.168.18.115:5000`. This is a likely
   explanation; we did not read the code to confirm it.
2. **File in use.** `/publish sample_files/big1.bin` gave `PermissionError(13 ... used by another
   process)`. Fix: use a new file name (big4.bin).
3. **big5.bin not visible on PC 2.** After publishing big5.bin on A, A and B listed it but C and D did
   not, even after several minutes. At the same time `/holders big4.bin` gave `min=1 max=2` on PC 1
   and `min=2 max=3` on PC 2. Restarting C left it seeing no peers while A listed C. Cause not
   established.
4. **Clean restart.** We closed all peers, allowed every Python entry in Windows Firewall for Private
   and Public networks on both PCs, deleted the old `storage_*` folders and started the four peers
   again with the LAN address. After that all four saw each other, big5.bin reached everybody and the
   download test passed. We changed three things at once, so we cannot say which one fixed it.
5. **Ping blocked.** `ping 192.168.18.115` from PC 2 timed out although the application worked.
