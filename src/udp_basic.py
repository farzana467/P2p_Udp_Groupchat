"""Minimal UDP peer: receives packets in a thread, sends CHAT from keyboard.

Run two terminals:
  python src/udp_basic.py 5001 5002     # my_port, other_port
  python src/udp_basic.py 5002 5001
"""
import socket
import sys
import threading
import protocol as p


def disable_udp_connreset(sock):
    """Windows only: stop 'port unreachable' errors from breaking recvfrom."""
    if sys.platform != "win32":
        return
    try:
        import ctypes
        SIO_UDP_CONNRESET = 0x9800000C
        false_val = ctypes.c_ulong(0)
        returned = ctypes.c_ulong(0)
        ctypes.windll.ws2_32.WSAIoctl(
            ctypes.c_size_t(sock.fileno()), SIO_UDP_CONNRESET,
            ctypes.byref(false_val), 4, None, 0,
            ctypes.byref(returned), None, None)
    except Exception:
        pass  # not critical, receiver() also handles the error


def receiver(sock):
    while True:
        try:
            data, addr = sock.recvfrom(2048)
        except ConnectionResetError:
            continue  # ignore Windows "port unreachable" report
        except OSError:
            break  # socket closed
        msg = p.unpack(data)
        if msg is None:
            print("[!] dropped invalid packet from", addr)
            continue
        name = p.TYPE_NAMES.get(msg["type"], "UNKNOWN")
        print(f"[{name}] from peer {msg['sender_id']} seq={msg['seq']}: "
              f"{msg['payload'].decode(errors='replace')}")


def main():
    if len(sys.argv) != 3:
        print("Usage: python src/udp_basic.py <my_port> <other_port>")
        return
    my_port, other_port = int(sys.argv[1]), int(sys.argv[2])

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    disable_udp_connreset(sock)
    sock.bind(("0.0.0.0", my_port))

    threading.Thread(target=receiver, args=(sock,), daemon=True).start()

    seq = 0
    print(f"Peer {my_port} ready. Type a message and press Enter.")
    while True:
        text = input()
        seq += 1
        pkt = p.pack(p.CHAT, sender_id=my_port, seq_num=seq,
                     payload=text.encode())
        try:
            sock.sendto(pkt, ("127.0.0.1", other_port))
        except OSError as e:
            print("[!] send failed:", e)


if __name__ == "__main__":
    main()