# 1. Introduction and background (Aafia)

## 1.1 Problem
Chat and file-sharing tools usually use TCP and a central server. The server is a single point of
failure and a bottleneck. [Write 3-4 sentences: what happens when it goes down, why all traffic
through one machine is a problem.]

## 1.2 Our solution
We built a serverless peer-to-peer group communication system on UDP. Every participant is both client
and server. It provides [list the 7 functions from the assignment in your own words: discovery and
membership, group chat, reliable transfer over UDP, distributed file storage with 2 replicas,
file availability when joining, multi-source download, fault tolerance].

## 1.3 Background (study notes to summarize in 1-2 paragraphs each)
- UDP versus TCP: what UDP lacks (reliability, ordering, duplicate protection) [RFC 768, RFC 793].
- How TCP achieves reliability: sequence numbers, acknowledgements, retransmission timers,
  sliding window, RTT estimation [RFC 6298, Karn and Partridge].
- How BitTorrent distributes data: pieces, many peers uploading at once, integrity check per piece [BEP 3].
- How P2P systems find data: DHT and hashing ideas (Chord, rendezvous hashing).

## 1.4 Overview of this report
[One sentence per section: protocol and design, results, demo and testing, limitations.]
