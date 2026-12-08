# Bug fix notes (5 Dec 2026): 5 peers, 5% loss, 30 MB file

## What was reproduced and what was not
- Bug 4 (IDs instead of names): reproduced. Cause: the demo replaced the join/leave callbacks AFTER
  the peer had started, so peers that registered in the first milliseconds were never put into the
  name table. Fixed: the peer table now keeps names (`peer_name`), and callbacks are passed to the
  constructor (no race).
- Bug 1 (peers marked as left): NOT reproduced on a Linux test machine with 5 separate processes at 5%
  loss with 8 MB and 30 MB files (only the killed peer was removed). Reading the code and writing
  targeted tests exposed three real defects that match the reported symptoms:
  1. Liveness counted only heartbeats and delivered data. ACKs were ignored, so a peer that was busy
     receiving our data (it answers with ACKs only) was removed as soon as its heartbeats were late.
  2. When two live peers had removed each other, nothing ever reconnected them: rediscovery only
     happened at join time. Views stayed different forever ("Omar sees only Hina").
  3. When the reliability layer gave up on a peer, its stream was destroyed permanently and every later
     reliable send to it failed until restart.
- To check 2 (Zara 134 of 1920 chunks): it is the speed of the takeover, not a loss of chunks. Only 4
  parallel fetches were used (about 13 chunks per second at 5% loss). Now 12. After 60 s Zara held 940
  of 1920 chunks (the expected share), min=2 max=2 copies.

## What changed
- reliability.py: any valid packet is recorded as a sign of life (`last_rx`); a failed peer keeps its stream,
  is probed every 5 s and resumes automatically.
- discovery.py: timeout uses the newest sign of life of any kind; heartbeats carry the member list (gossip) so
  views converge; `peer_name()`.
- filestore.py: constructor hooks `on_chat/on_joined/on_left`; 12 fetch threads; the inventory of a removed
  peer is kept for 60 s and counted only while the peer is in the table.
- demo_files.py: names from the peer table; `/pm` included.
- docs/protocol_spec.md updated (HEARTBEAT payload, failure handling, liveness, inventory).
- tests/test_membership_under_load.py: 4 new tests (3 fail on the old code, all pass now).
