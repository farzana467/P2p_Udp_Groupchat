"""Interactive demo: chat + distributed file storage + multi-source download.
  python src/demo_files.py 5001 --name Ali
  python src/demo_files.py 5002 --name Sara --bootstrap 127.0.0.1:5001
Commands: /gen name MB, /publish path, /files, /stored, /holders name, /download name [dest],
/peers, /leave, /quit, or text to chat. Options: --loss 0.1, --lan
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
    holder = {}

    def name_of(pid):
        return holder["node"].pm.peer_name(pid)

    def on_chat(msg, addr):
        print("<%s> %s" % (name_of(msg["sender_id"]), msg["payload"].decode(errors="replace")))

    node = FileNode(a.port, "storage_%d" % a.port, name=a.name, bootstrap=boot,
                    broadcast_port=a.port if a.lan else None, loss_rate=a.loss,
                    on_chat=on_chat,
                    on_joined=lambda i: print("[+] %s joined" % i["name"]),
                    on_left=lambda pid, r: print("[-] %s left (%s)" % (name_of(pid), r)))
    holder["node"] = node
    pm = node.pm

    print("%s (id %d) on UDP %d." % (pm.name, node.my_id, node.port))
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
                if not pm.get_peers():
                    print("  (no peers yet)")
            elif cmd == "/pm":
                # private one-to-one message: /pm <name> <text>
                if len(args) < 2:
                    print("  usage: /pm <name> <text>")
                else:
                    match = [i for i in pm.get_peers() if i["name"].lower() == args[0].lower()]
                    if not match:
                        print("  no such peer (see /peers)")
                    else:
                        pm.send_to(match[0]["id"], p.CHAT, ("[private] " + " ".join(args[1:])).encode())
                        print("  sent privately to", match[0]["name"])
            elif cmd == "/gen":
                os.makedirs("sample_files", exist_ok=True)
                path = os.path.join("sample_files", args[0])
                mb = float(args[1]) if len(args) > 1 else 3
                rnd = random.Random(args[0])
                with open(path, "wb") as f:
                    f.write(rnd.randbytes(int(mb * 1024 * 1024)))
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
