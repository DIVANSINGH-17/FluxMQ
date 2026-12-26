"""Independent encoders and frame reader shared by the local integration tests."""

import struct
import zlib

MAX_BODY = 1024 * 1024


def frame(body):
    return struct.pack("!I", len(body)) + body


def disk_record(body):
    header = struct.pack("!4sII", b"FMQ1", len(body), zlib.crc32(body))
    return header + struct.pack("!I", zlib.crc32(header)) + body


def receive_exact(sock, size):
    result = bytearray()
    while len(result) < size:
        chunk = sock.recv(size - len(result))
        if not chunk:
            raise EOFError("incomplete response")
        result.extend(chunk)
    return bytes(result)


def receive_frame(sock):
    length, = struct.unpack("!I", receive_exact(sock, 4))
    if not 1 <= length <= MAX_BODY:
        raise ValueError(f"invalid response length {length}")
    return receive_exact(sock, length)
