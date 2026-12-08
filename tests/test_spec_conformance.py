# Protocol conformance (interoperability) test:
# Checks that an independent packet implementation (my_pack, my_unpack) matches src/protocol.py byte for byte.

import os
import struct
import sys
import zlib

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import protocol as p      

# Packet header (all fields big-endian), from section 1 of the protocol spec:
# version(1) msg_type(1) flags(1) sender_id(4) seq_num(4) ack_num(4)
# payload_len(2) checksum(2) = 19 bytes
# Checksum = low 16 bits of CRC-32 over (header with checksum field = 0) + payload.

MY_FORMAT = "!BBBIIIHH"          # "!" = big-endian (network byte order)
MY_HEADER_SIZE = struct.calcsize(MY_FORMAT)

def my_pack(msg_type, sender_id, seq_num=0, ack_num=0, payload=b"", flags=0):
    # Build a packet: header (with correct checksum) followed by the payload.
    version = 1

    # Pack the header with the checksum field set to 0
    header_zero = struct.pack(MY_FORMAT, version, msg_type, flags, sender_id, seq_num, ack_num, len(payload), 0)
                              
    # The checksum covers the zeroed header plus the payload (low 16 bits of CRC-32)
    checksum = zlib.crc32(header_zero + payload) & 0xFFFF

    # Pack the header again with the real checksum, then append the payload
    header = struct.pack(MY_FORMAT, version, msg_type, flags, sender_id, seq_num, ack_num, len(payload), checksum)
    return header + payload


def my_unpack(data):
    """Parse a packet into a dict, or return None if the packet is invalid."""
    # Invalid case 1: too short to contain a full header
    if len(data) < MY_HEADER_SIZE:
        return None
    (version, msg_type, flags, sender_id,
     seq, ack, payload_len, checksum) = struct.unpack(MY_FORMAT, data[:MY_HEADER_SIZE])
    
    # Invalid case 2: unsupported protocol version
    if version != 1:
        return None
    
    # Invalid case 3: fewer payload bytes than payload_len announces (truncated)
    payload = data[MY_HEADER_SIZE:MY_HEADER_SIZE + payload_len]
    if len(payload) < payload_len:
        return None
    
    # Invalid case 4: checksum mismatch. Recompute it with the checksum field zeroed.
    header_zero = struct.pack(MY_FORMAT, version, msg_type, flags,
                              sender_id, seq, ack, payload_len, 0)
    if (zlib.crc32(header_zero + payload) & 0xFFFF) != checksum:
        return None
    return {"type": msg_type, "flags": flags, "sender_id": sender_id,
            "seq": seq, "ack": ack, "payload": payload}

# Sample packets covering different message types, flags, ID ranges and payload sizes
SAMPLES = [
    dict(msg_type=p.CHAT, sender_id=7, seq_num=3, ack_num=0, payload=b"hello", flags=p.FLAG_RELIABLE),
    dict(msg_type=p.ACK, sender_id=2, seq_num=0, ack_num=41, payload=b"", flags=0),
    dict(msg_type=p.HEARTBEAT, sender_id=0xFFFFFFFF, seq_num=0, ack_num=0, payload=b"", flags=0),
    dict(msg_type=p.CHUNK_DATA, sender_id=123456, seq_num=99999, ack_num=5, payload=bytes(range(256)) * 5, flags=1),
]

def test_header_size_is_19():
    # Both implementations must agree on the 19-byte header from the spec
    assert MY_HEADER_SIZE == 19 and p.HEADER_SIZE == 19


def test_big_endian_layout():
    # sender_id starts at byte 3 and seq_num at byte 7, both big-endian
    pkt = p.pack(p.CHAT, 0x01020304, seq_num=0x0A0B0C0D)
    assert pkt[3:7] == b"\x01\x02\x03\x04", "sender_id must be big-endian at offset 3"
    assert pkt[7:11] == b"\x0a\x0b\x0c\x0d", "seq_num must be big-endian at offset 7"


def test_my_pack_matches_reference():
    # My independent packer must produce byte-for-byte identical packets
    for s in SAMPLES:
        assert my_pack(**s) == p.pack(**s), "my_pack differs from protocol.pack for %r" % s["msg_type"]


def test_reference_accepts_my_packets():
    # The reference parser must accept packets built by my packer
    for s in SAMPLES:
        msg = p.unpack(my_pack(**s))
        assert msg is not None and msg["payload"] == s["payload"] and msg["seq"] == s["seq_num"]


def test_my_unpack_accepts_reference_packets():
    # My parser must give the same result as the reference parser
    for s in SAMPLES:
        msg = my_unpack(p.pack(**s))
        assert msg == p.unpack(p.pack(**s)), "my_unpack differs on %r" % s["msg_type"]


def test_both_reject_bad_packets():
    # Corrupted payload, wrong version, truncated packet and too-short packet
    good = bytearray(p.pack(p.CHAT, 7, seq_num=1, payload=b"hello"))
    corrupted = bytearray(good); corrupted[-1] ^= 0xFF
    wrong_version = bytearray(good); wrong_version[0] = 2
    truncated = bytes(good[:-1])
    too_short = bytes(good[:5])
    for bad in (bytes(corrupted), bytes(wrong_version), truncated, too_short):
        assert p.unpack(bad) is None, "protocol.unpack accepted a bad packet"
        assert my_unpack(bad) is None, "my_unpack accepted a bad packet"


def test_payload_size_limit():
    # A payload of exactly 1400 bytes is valid and round-trips in both implementations;
    # 1401 bytes exceeds the limit, so the reference packer must raise ValueError.
    data = b"x" * 1400
    pkt = p.pack(p.CHUNK_DATA, 1, payload=data)
    assert p.unpack(pkt)["payload"] == data
    assert my_unpack(pkt)["payload"] == data
    try:
        p.pack(p.CHUNK_DATA, 1, payload=b"x" * 1401)
    except ValueError:
        pass
    else:
        raise AssertionError("protocol.pack accepted a 1401-byte payload")


def test_header_bit_flip_detected():
    # The checksum covers the header too: flipping one bit of sender_id (byte 3) must make both parsers reject the packet.
    pkt = bytearray(p.pack(p.CHAT, 7, seq_num=1, payload=b"hello"))
    pkt[3] ^= 0x01
    assert p.unpack(bytes(pkt)) is None, "protocol.unpack missed a corrupted header"
    assert my_unpack(bytes(pkt)) is None, "my_unpack missed a corrupted header"


if __name__ == "__main__":
    tests = [test_header_size_is_19, test_big_endian_layout, test_my_pack_matches_reference,
             test_reference_accepts_my_packets, test_my_unpack_accepts_reference_packets,
             test_both_reject_bad_packets, test_payload_size_limit,
             test_header_bit_flip_detected]
    for t in tests:
        print("running", t.__name__)
        t()
        print("  OK")
    print("all conformance tests passed (%d tests)" % len(tests))