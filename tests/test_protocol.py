import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import protocol as p

def test_roundtrip():
    pkt = p.pack(p.CHAT, 7, seq_num=3, payload=b"hello")
    msg = p.unpack(pkt)
    assert msg["type"] == p.CHAT and msg["sender_id"] == 7
    assert msg["seq"] == 3 and msg["payload"] == b"hello"

def test_corruption_detected():
    pkt = bytearray(p.pack(p.CHAT, 7, payload=b"hello"))
    pkt[-1] ^= 0xFF
    assert p.unpack(bytes(pkt)) is None

if __name__ == "__main__":
    test_roundtrip(); test_corruption_detected()
    print("all tests passed")