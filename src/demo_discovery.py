"""Interactive demo: peer discovery + membership + simple group chat.

Open 4 terminals. First peer (no bootstrap):
  python src/demo_discovery.py 5001 --name Ali
Others point to any existing peer:
  python src/demo_discovery.py 5002 --name Sara --bootstrap 127.0.0.1:5001
  python src/demo_discovery.py 5003 --name Omar --bootstrap 127.0.0.1:5001
  python src/demo_discovery.py 5004 --name Hina --bootstrap 127.0.0.1:5002

On a real LAN (each laptop, same port, no bootstrap needed):
  python src/demo_discovery.py 5000 --name Ali --lan

Commands:  /peers   list online peers
           /leave   leave gracefully      /quit   stop abruptly (simulates a crash)
           any other text is sent as a reliable CHAT message to all peers.
Add  --loss 0.2  to simulate 20% packet loss.
"""
import argparse
import protocol as p
from discovery import PeerManager


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("port", type=int)
    ap.add_argument("--name", default="")
    ap.add_argument("--bootstrap", action="append", default=[], help="host:port (repeatable)")
    ap.add_argument("--lan", action="store_true", help="also broadcast JOIN on the LAN")
    ap.add_argument("--loss", type=float, default=0.0)
    a = ap.parse_args()

    boot = []
    for b in a.bootstrap:
        h, pt = b.rsplit(":", 1)
        boot.append((h, int(pt)))

    names = {}

    def on_joined(info):
        names[info["id"]] = info["name"]
        print(f"[+] {info['name']} joined from {info['addr'][0]}:{info['addr'][1]}")

    def on_left(pid, reason):
        print(f"[-] {names.get(pid, pid)} left ({reason})")

    def on_message(msg, addr):
        if msg["type"] == p.CHAT:
            who = names.get(msg["sender_id"], msg["sender_id"])
            print(f"<{who}> {msg['payload'].decode(errors='replace')}")

    pm = PeerManager(a.port, name=a.name, bootstrap=boot,
                     broadcast_port=a.port if a.lan else None, loss_rate=a.loss,
                     on_message=on_message, on_peer_joined=on_joined, on_peer_left=on_left)
    print(f"{pm.name} (id {pm.my_id}) listening on UDP {pm.port}. "
          f"Commands: /peers /leave /quit, or type to chat.")
    while True:
        try:
            text = input()
        except (EOFError, KeyboardInterrupt):
            break
        if text == "/quit":
            pm.close()
            return
        if text == "/leave":
            pm.leave()
            return
        if text == "/peers":
            for i in pm.get_peers():
                print(f"  {i['name']} (id {i['id']}) at {i['addr'][0]}:{i['addr'][1]}")
            if not pm.get_peers():
                print("  (no peers yet)")
        elif text:
            pm.broadcast_reliable(p.CHAT, text.encode())
    pm.close()


if __name__ == "__main__":
    main()
