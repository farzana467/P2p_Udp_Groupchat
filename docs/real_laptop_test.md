# Test on real laptops (Eesha)

Goal: check that everything also works across separate computers, not only on localhost.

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

## Checklist (fill in)
| Test | Result (OK/Fail) | Notes |
|---|---|---|
| Every laptop sees all others with `/peers` | | |
| Chat from each laptop reaches all | | |
| `/publish` of a 10 MB file from A | | |
| `/stored` shows each laptop holds only part of the file | | |
| `/download` on D works, compare file size with the original | | |
| Close laptop B's program during a download, download still finishes | | |
| `/holders` shows 2 copies again after 10 s | | |
| Time of the 10 MB download (seconds) | | |

## Problems and fixes
- Peers do not find each other: check the IP address and that both are on the same network; try
  `ping <IP>`; check the firewall; try a phone hotspot.
- Use different folders if two programs run on one laptop (each peer creates `storage_<port>`).
Write down every problem you hit and how you solved it; this goes into the report (testing section).
