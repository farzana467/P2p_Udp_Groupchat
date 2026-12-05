# 4. Testing, demonstration and limitations (Eesha)

## 4.1 Automated tests
List the four test files and what each checks:
- tests/test_protocol.py: pack/unpack, checksum detects corruption
- tests/test_reliability.py: 200 messages at 20% loss arrive once and in order; 4 peers all-to-all;
  failure detection; no false failure under heavy loss
- tests/test_discovery.py: 4 peers discover each other, with loss, crash and leave detection, restart and rejoin
- tests/test_filestore.py: 2 replicas per chunk, no peer holds a whole file, multi-source download with
  hash check, crash during download, re-replication, join takeover

## 4.2 Real laptop tests
[Copy the table from docs/real_laptop_test.md with your results, the network used, problems and fixes.]

## 4.3 Live demo
[Summarize the demo steps from docs/demo_script.md and what the audience sees.]

## 4.4 Limitations
- No congestion control.
- A peer that the reliability layer declared failed must restart to rejoin.
- With more than about 15% packet loss a live peer can be removed by mistake (heartbeat timeout).
- Control messages are JSON (not compact binary).
- No encryption or authentication; peer ids are not verified.
- Membership lists must fit in one packet (about 15-20 peers).
- Broadcast discovery can be blocked on some networks; a bootstrap address is the fallback.

## 4.5 Possible extensions
Encryption of chat and files, private one-to-one messages, a global chat history, congestion control,
peer authentication.
