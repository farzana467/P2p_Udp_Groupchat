"""Protocol definition: header format, message types, pack/unpack.

Header (19 bytes, big-endian / network byte order):
  version     1 byte   (B)
  msg_type    1 byte   (B)
  flags       1 byte   (B)
  sender_id   4 bytes  (I)
  seq_num     4 bytes  (I)
  ack_num     4 bytes  (I)
  payload_len 2 bytes  (H)
  checksum    2 bytes  (H)  CRC32 low 16 bits over header(checksum=0)+payload
"""
import struct
import zlib

VERSION = 1
HEADER_FORMAT = "!BBBIIIHH"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)  # 19
MAX_PAYLOAD = 1400  # keeps packet under typical MTU (1500)

# Message types
JOIN = 1
JOIN_ACK = 2
LEAVE = 3
HEARTBEAT = 4
CHAT = 5
ACK = 6
FILE_LIST = 7
CHUNK_MAP = 8
CHUNK_REQUEST = 9
CHUNK_DATA = 10

TYPE_NAMES = {
    JOIN: "JOIN", JOIN_ACK: "JOIN_ACK", LEAVE: "LEAVE",
    HEARTBEAT: "HEARTBEAT", CHAT: "CHAT", ACK: "ACK",
    FILE_LIST: "FILE_LIST", CHUNK_MAP: "CHUNK_MAP",
    CHUNK_REQUEST: "CHUNK_REQUEST", CHUNK_DATA: "CHUNK_DATA",
}

# Flags (bit field)
FLAG_RELIABLE = 0x01   # receiver must ACK this packet
FLAG_RETRANSMIT = 0x02


def _checksum(data: bytes) -> int:
    return zlib.crc32(data) & 0xFFFF


def pack(msg_type, sender_id, seq_num=0, ack_num=0, payload=b"", flags=0):
    """Build a packet (header + payload) ready to send over UDP."""
    if len(payload) > MAX_PAYLOAD:
        raise ValueError("payload too large")
    header = struct.pack(HEADER_FORMAT, VERSION, msg_type, flags,
                         sender_id, seq_num, ack_num, len(payload), 0)
    csum = _checksum(header + payload)
    header = struct.pack(HEADER_FORMAT, VERSION, msg_type, flags,
                         sender_id, seq_num, ack_num, len(payload), csum)
    return header + payload


def unpack(data: bytes):
    """Parse a packet. Returns a dict, or None if invalid/corrupted."""
    if len(data) < HEADER_SIZE:
        return None
    (version, msg_type, flags, sender_id, seq_num,
     ack_num, payload_len, csum) = struct.unpack(HEADER_FORMAT, data[:HEADER_SIZE])
    if version != VERSION:
        return None
    payload = data[HEADER_SIZE:HEADER_SIZE + payload_len]
    if len(payload) != payload_len:
        return None
    zeroed = struct.pack(HEADER_FORMAT, version, msg_type, flags,
                         sender_id, seq_num, ack_num, payload_len, 0)
    if _checksum(zeroed + payload) != csum:
        return None
    return {"type": msg_type, "flags": flags, "sender_id": sender_id,
            "seq": seq_num, "ack": ack_num, "payload": payload}