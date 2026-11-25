"""Interactive demo: P2P chat + distributed file storage + multi-source download.

Open 4 terminals (each peer keeps its chunks in its own folder  storage_<port>/ ):
  python src/demo_files.py 5001 --name Ali
  python src/demo_files.py 5002 --name Sara --bootstrap 127.0.0.1:5001
  python src/demo_files.py 5003 --name Omar --bootstrap 127.0.0.1:5001
  python src/demo_files.py 5004 --name Hina --bootstrap 127.0.0.1:5002

Typical demo (in any terminal):
  /gen big1.bin 3          create a 3 MB random test file in ./sample_files/
  /publish sample_files/big1.bin
  /gen big2.bin 3
  /publish sample_files/big2.bin
  /files                   list shared files (known to every peer)
  /stored                  how many chunks THIS peer stores (never the whole file)
  /holders big1.bin        how many copies of each chunk exist
  /download big1.bin       (in another terminal) fetch from several peers in parallel
  -> while it downloads, press Ctrl+C in a peer terminal (or type /quit there) to crash it.

Other commands: /peers  /leave  /quit (abrupt stop = crash)  or type text to chat.
Options: --loss 0.1 simulates 10% packet loss, --lan broadcasts JOIN on the LAN.
"""
import argparse
import os
import random

import protocol as p
from filestore import FileNode


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("port", type=int)
    ap.add_argument("--name", default="")
    ap.add_argument("--bootstrap", action="append", default=[], help="host:port (repeatable)")
    ap.add_argument("--lan", action="store_true")
    ap.add_argument("--loss", type=float, default=0.0)
    a = ap.parse_args()

    boot = []
    for b in a.bootstrap:
        h, pt = b.rsplit(":", 1)
        boot.append((h, int(pt)))
    names = {}

    def on_message(msg, addr):
        if msg["type"] == p.CHAT:
            print("<%s> %s" % (names.get(msg["sender_id"], msg["sender_id"]),
                               msg["payload"].decode(errors="replace")))

    node = FileNode(a.port, "storage_%d" % a.port, name=a.name, bootstrap=boot,
                    broadcast_port=a.port if a.lan else None, loss_rate=a.loss)
    pm = node.pm
    pm.on_message_chat = None
    orig = node._on_message

    def combined(msg, addr):          # chat + file messages share one channel
        if msg["type"] == p.CHAT:
            on_message(msg, addr)
        else:
            orig(msg, addr)
    pm.on_message = combined
    pm.on_peer_joined = lambda i: (names.__setitem__(i["id"], i["name"]),
                                   print("[+] %s joined" % i["name"]), node._on_joined(i))
    pm.on_peer_left = lambda pid, r: (print("[-] %s left (%s)" % (names.get(pid, pid), r)),
                                      node._on_left(pid, r))

    print("%s (id %d) on UDP %d. Commands: /gen /publish /files /stored /holders /download "
          "/peers /leave /quit" % (pm.name, node.my_id, node.port))
    while True:
        try:
            line = input().strip()
        except (EOFError, KeyboardInterrupt):
            break
        if not line:
            continue
        cmd, *args = line.split()
        try:
            if cmd == "/quit":
                node.close()
                return
            elif cmd == "/leave":
                node.leave()
                return
            elif cmd == "/peers":
                for i in pm.get_peers():
                    print("  %s (id %d) %s:%d" % (i["name"], i["id"], i["addr"][0], i["addr"][1]))
            elif cmd == "/gen":
                os.makedirs("sample_files", exist_ok=True)
                path = os.path.join("sample_files", args[0])
                mb = float(args[1]) if len(args) > 1 else 3
                rnd = random.Random(args[0])
                with open(path, "wb") as f:
                    f.write(bytes(rnd.getrandbits(8) for _ in range(int(mb * 1024 * 1024))))
                print("  created", path)
            elif cmd == "/publish":
                print("  publishing (splitting into chunks and distributing)...")
                fid = node.publish(args[0])
                print("  published as", fid)
            elif cmd == "/files":
                for m in node.list_files():
                    print("  %s  %.2f MB  %d chunks  id %s" % (m["name"], m["size"] / 1048576,
                                                              m["n"], m["fid"]))
                if not node.list_files():
                    print("  (no files yet)")
            elif cmd == "/stored":
                for m in node.list_files():
                    print("  %s: this peer stores %d of %d chunks" % (
                        m["name"], len(node.local.get(m["fid"], ())), m["n"]))
            elif cmd == "/holders":
                m = node.find_manifest(args[0])
                h = node.chunk_holders(m["fid"])
                counts = [len(h.get(i, ())) for i in range(m["n"])]
                print("  %s: copies per chunk min=%d max=%d (known to this peer)" % (
                    m["name"], min(counts), max(counts)))
            elif cmd == "/download":
                dest = args[1] if len(args) > 1 else "downloaded_" + args[0]
                last = [0]

                def prog(done, total):
                    if done // 20 != last[0] // 20 or done == total:
                        print("  ... %d/%d chunks" % (done, total))
                    last[0] = done
                st = node.download(args[0], dest, progress=prog)
                print("  DONE -> %s | %.2fs | %.0f KB/s | sources(chunks): %s | retries: %d" % (
                    dest, st["seconds"], st["throughput_KBps"], st["chunks_by_source"],
                    st["retries"]))
            elif line.startswith("/"):
                print("  unknown command")
            else:
                pm.broadcast_reliable(p.CHAT, line.encode())
        except Exception as e:
            print("  error:", repr(e))
    node.close()


if __name__ == "__main__":
    main()
