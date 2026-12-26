"""Exercise the real server with both the C++ CLI and independently encoded frames."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
import socket
import struct
import subprocess
import sys
import tempfile
import unittest

from wire import MAX_BODY, disk_record, frame, receive_frame


EXECUTABLE = sys.argv.pop(1)


class BrokerNetworkTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = subprocess.Popen([EXECUTABLE, "serve", "0"], stdout=subprocess.PIPE)
        cls.addClassCleanup(cls.stop_server)
        greeting = cls.server.stdout.readline()
        if not greeting.startswith(b"Listening on 127.0.0.1:"):
            raise RuntimeError(f"server failed to start: {greeting!r}")
        cls.port = int(greeting.split(b":")[1])

    @classmethod
    def stop_server(cls):
        cls.server.terminate()
        cls.server.wait(timeout=5)
        cls.server.stdout.close()

    def connect(self):
        return socket.create_connection(("127.0.0.1", self.port), timeout=5)

    def cli(self, command, *args, error=False):
        result = subprocess.run([EXECUTABLE, command, str(self.port), *args],
                                capture_output=True, timeout=5)
        self.assertEqual(result.returncode, 1 if error else 0, result.stderr)
        return result.stderr if error else result.stdout

    def test_separate_clients_share_one_log(self):
        self.assertEqual(self.cli("create", "orders"), b"created\n")
        self.assertEqual(self.cli("append", "orders", "placed"), b"0\n")
        self.assertEqual(self.cli("create", "orders"), b"topic already exists\n")
        self.assertEqual(self.cli("read", "orders", "0"), b"record: placed\n")
        self.assertEqual(self.cli("read", "orders", "1"), b"caught up\n")
        self.assertEqual(self.cli("append", "orders", "shipped"), b"1\n")
        self.assertEqual(self.cli("read", "orders", "1"), b"record: shipped\n")
        self.assertEqual(self.cli("read", "orders", "0"), b"record: placed\n")
        self.assertEqual(self.cli("read", "orders", "3", error=True), b"offset beyond end of topic\n")
        self.assertEqual(self.cli("read", "absent", "0", error=True), b"unknown topic\n")
        self.assertEqual(self.cli("read", "orders", "-1", error=True), b"invalid offset\n")

    def test_group_commands(self):
        self.cli("create", "lunch")
        self.cli("create", "dinner")
        self.cli("append", "lunch", "Pizza")
        self.cli("append", "dinner", "Soup")
        self.assertEqual(self.cli("position", "lunch", "cooks"), b"next offset: 0\n")
        order = self.cli("poll", "lunch", "cooks")
        self.assertRegex(order, rb"^offset: 0\nreceipt: [0-9]+\nrecord: Pizza\n$")
        receipt = order.splitlines()[1].split()[1].decode()
        self.assertIn(b"group busy", self.cli("poll", "lunch", "cooks", error=True))
        self.assertIn(b"Pizza", self.cli("poll", "lunch", "billing"))
        self.assertIn(b"Soup", self.cli("poll", "dinner", "cooks"))
        for topic, group in [("dinner", "cooks"), ("lunch", "billing")]:
            self.assertIn(b"invalid", self.cli("commit", topic, group, "0", receipt, error=True))
        self.assertEqual(self.cli("commit", "lunch", "cooks", "0", receipt), b"next offset: 1\n")
        self.assertEqual(self.cli("poll", "lunch", "cooks"), b"caught up\n")
        self.assertEqual(self.cli("position", "lunch", "billing"), b"next offset: 0\n")
        self.assertEqual(self.cli("read", "lunch", "0"), b"record: Pizza\n")
        self.assertIn(b"unknown topic", self.cli("poll", "absent", "cooks", error=True))
        self.assertIn(b"invalid receipt", self.cli("commit", "lunch", "cooks", "0", "-1", error=True))

    def test_partition_commands(self):
        for count in ("0", "1025", "-1", "65536", "2x"):
            self.assertIn(b"partition count", self.cli("create", "bar", "--partitions", count, error=True))
        self.assertIn(b"unknown topic", self.cli("partitions", "bar", error=True))
        self.assertEqual(self.cli("create", "bar", "--partitions", "2"), b"created\n")
        self.assertIn(b"different partition count", self.cli("create", "bar", error=True))
        self.assertEqual(self.cli("partitions", "bar"), b"2\n")
        for invalid in ("2", "-1", "65536", "1x"):
            self.assertIn(b"invalid partition",
                          self.cli("append", "bar", "bad", "--partition", invalid, error=True))
        station = ("--partition", "1")
        self.assertEqual(self.cli("append", "bar", "--partition"), b"0\n")
        self.assertEqual(self.cli("append", "bar", "Coffee", *station), b"0\n")
        self.assertEqual(self.cli("read", "bar", "0", *station), b"record: Coffee\n")
        self.assertEqual(self.cli("read", "bar", "0"), b"record: --partition\n")
        order = self.cli("poll", "bar", "cooks", *station)
        self.assertTrue(order.endswith(b"record: Coffee\n"))
        receipt = order.splitlines()[1].split()[1].decode()
        self.assertEqual(self.cli("commit", "bar", "cooks", "0", receipt, *station), b"next offset: 1\n")
        self.assertEqual(self.cli("position", "bar", "cooks", *station), b"next offset: 1\n")
        self.assertEqual(self.cli("position", "bar", "cooks"), b"next offset: 0\n")

    def test_partition_frame_boundaries(self):
        topic = b"\x00\x01p"
        with self.connect() as sock:
            for body in (b"\x41" + topic + b"\0\0", b"\x41" + topic + b"\x04\x01",
                         b"\x42" + topic + b"\0", b"\x47" + topic + b"\0\0"):
                sock.sendall(frame(body))
                self.assertEqual(receive_frame(sock), b"\x05")
            sock.sendall(frame(b"\x41" + topic + struct.pack("!H", 1024)))
            self.assertEqual(receive_frame(sock), b"\x00")
            sock.sendall(frame(b"\x07" + topic))
            self.assertEqual(receive_frame(sock), b"\x00\x04\x00")
            sock.sendall(frame(b"\x42" + topic + struct.pack("!H", 1024)))
            self.assertEqual(receive_frame(sock), b"\x09")
            last = topic + struct.pack("!H", 1023)
            payload = b"p" * (MAX_BODY - 6)
            sock.sendall(frame(b"\x42" + last + payload))
            self.assertEqual(receive_frame(sock), struct.pack("!BQ", 0, 0))
            sock.sendall(frame(b"\x43" + last + struct.pack("!Q", 0)))
            self.assertEqual(receive_frame(sock), b"\x00" + payload)

    def test_partial_request_does_not_block_another_client(self):
        with self.connect() as slow:
            slow.sendall(frame(b"\x01\x00\x04slow"))
            self.assertEqual(receive_frame(slow), b"\x00")
            append = frame(b"\x02\x00\x04slowfirst")
            slow.sendall(append[:-1])
            with self.connect() as fast:
                fast.sendall(frame(b"\x02\x00\x04slowsecond"))
                self.assertEqual(receive_frame(fast), b"\x00" + struct.pack("!Q", 0))
            slow.sendall(append[-1:])
            self.assertEqual(receive_frame(slow), b"\x00" + struct.pack("!Q", 1))
        self.assertEqual(self.cli("read", "slow", "0"), b"record: second\n")
        self.assertEqual(self.cli("read", "slow", "1"), b"record: first\n")

    def test_concurrent_append_offsets(self):
        self.cli("create", "race")

        def publish(producer):
            with self.connect() as sock:
                payloads = [f"{producer}/{i}".encode() for i in range(20)]
                sock.sendall(b"".join(frame(b"\x02\x00\x04race" + value) for value in payloads))
                offsets = []
                for _ in payloads:
                    status, offset = struct.unpack("!BQ", receive_frame(sock))
                    self.assertEqual(status, 0)
                    offsets.append(offset)
                self.assertEqual(offsets, sorted(offsets))
                return list(zip(offsets, payloads))

        with ThreadPoolExecutor(max_workers=8) as pool:
            records = sorted(pair for batch in pool.map(publish, range(8)) for pair in batch)
        self.assertEqual([offset for offset, _ in records], list(range(160)))
        with self.connect() as reader:
            reader.sendall(b"".join(frame(b"\x03\x00\x04race" + struct.pack("!Q", offset))
                                    for offset, _ in records))
            for _, payload in records:
                self.assertEqual(receive_frame(reader), b"\x00" + payload)

    def test_waiting_clients_resume_after_saturation(self):
        # Each acknowledged connection occupies one worker until we close it.
        with ExitStack() as sockets:
            active = []
            for i in range(4):
                sock = sockets.enter_context(self.connect())
                sock.sendall(frame(b"\x01\x00\x02w" + bytes([i])))
                self.assertEqual(receive_frame(sock), b"\x00")
                active.append(sock)
            waiting = []
            for i in range(12):
                sock = sockets.enter_context(self.connect())
                sock.sendall(frame(b"\x01\x00\x02q" + bytes([i])))
                sock.shutdown(socket.SHUT_WR)
                waiting.append(sock)
            for sock in active:
                sock.close()
            for sock in waiting:
                self.assertEqual(receive_frame(sock), b"\x00")

    def test_stream_boundaries_and_payloads(self):
        with self.connect() as sock:
            create = frame(b"\x01\x00\x01x")
            for byte in create:
                sock.sendall(bytes([byte]))
            self.assertEqual(receive_frame(sock), b"\x00")

            payload = b"a\0b\n\xff"
            append = b"\x02\x00\x01x"
            read = b"\x03\x00\x01x"
            sock.sendall(frame(append + payload) + frame(append))
            self.assertEqual(receive_frame(sock), b"\x00" + struct.pack("!Q", 0))
            self.assertEqual(receive_frame(sock), b"\x00" + struct.pack("!Q", 1))
            for offset, expected in enumerate([b"\x00" + payload, b"\x00", b"\x02"]):
                sock.sendall(frame(read + struct.pack("!Q", offset)))
                self.assertEqual(receive_frame(sock), expected)
            sock.sendall(frame(read + struct.pack("!Q", 2**64 - 1)))
            self.assertEqual(receive_frame(sock), b"\x04")

    def test_malformed_bodies_preserve_framing(self):
        with self.connect() as sock:
            for body in (b"\x01", b"\xff\x00\x01x", b"\x01\x00\x00", b"\x02\x00\x02x",
                         b"\x01\x00\x01yextra", b"\x03\x00\x01yshort",
                         b"\x04\x00\x01x\x00\x00", b"\x05\x00\x01x\x00\x01gincomplete",
                         b"\x06\x00\x01x\x00\x01gextra"):
                sock.sendall(frame(body))
                self.assertEqual(receive_frame(sock), b"\x05")
            sock.sendall(frame(b"\x01\x00\x01y"))
            self.assertEqual(receive_frame(sock), b"\x00")

    def test_bad_lengths_and_disconnects(self):
        self.cli("create", "z")
        incomplete_append = frame(b"\x02\x00\x01zpartial")[:-1]
        for wire in (b"\x00\x00", struct.pack("!I", 0), struct.pack("!I", MAX_BODY + 1),
                     incomplete_append):
            with self.connect() as sock:
                sock.sendall(wire)
                sock.shutdown(socket.SHUT_WR)
                self.assertEqual(sock.recv(1), b"")
        self.assertEqual(self.cli("read", "z", "0"), b"caught up\n")

    def test_largest_frame(self):
        with self.connect() as sock:
            sock.sendall(frame(b"\x01\x00\x01m"))
            self.assertEqual(receive_frame(sock), b"\x00")
            payload = b"p" * (MAX_BODY - 4)
            sock.sendall(frame(b"\x02\x00\x01m" + payload))
            self.assertEqual(receive_frame(sock), b"\x00" + struct.pack("!Q", 0))
            sock.sendall(frame(b"\x03\x00\x01m" + struct.pack("!Q", 0)))
            self.assertEqual(receive_frame(sock), b"\x00" + payload)
        self.assertTrue(self.cli("poll", "m", "big").endswith(b"record: " + payload + b"\n"))

    def test_client_request_bytes_and_incomplete_response(self):
        # Act as the server to check the C++ client's bytes independently.
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            listener.settimeout(5)
            port = listener.getsockname()[1]
            with subprocess.Popen([EXECUTABLE, "read", str(port), "orders", "258"],
                                  stdout=subprocess.PIPE, stderr=subprocess.PIPE) as client:
                conn, _ = listener.accept()
                with conn:
                    conn.settimeout(5)
                    self.assertEqual(receive_frame(conn), b"\x03\x00\x06orders" + struct.pack("!Q", 258))
                    conn.sendall(frame(b"\x00placed")[:-1])
                output, error = client.communicate(timeout=5)
                self.assertEqual(client.returncode, 1)
                self.assertEqual(output, b"")
                self.assertIn(b"complete response", error)




if __name__ == "__main__":
    unittest.main()
