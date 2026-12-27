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


class PersistentBrokerTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name) / "logs"
        self.command = [EXECUTABLE, "serve", "0", "--data-dir", str(self.directory)]
        self.start()
        self.addCleanup(self.stop)

    def start(self):
        self.server = subprocess.Popen(self.command, stdout=subprocess.PIPE)
        greeting = self.server.stdout.readline()
        self.assertTrue(greeting.startswith(b"Listening on 127.0.0.1:"), greeting)
        self.port = int(greeting.split(b":")[1])

    def stop(self):
        # SIGKILL skips normal shutdown, including C++ destructors.
        self.server.kill()
        self.server.wait(timeout=5)
        self.server.stdout.close()

    def request(self, body):
        with socket.create_connection(("127.0.0.1", self.port), timeout=5) as sock:
            sock.sendall(frame(body))
            return receive_frame(sock)

    def expect_start_failure(self, reason):
        result = subprocess.run(self.command, capture_output=True, timeout=5)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(reason, result.stderr)
        self.assertEqual(result.stdout, b"")

    def segments(self):
        return sorted(self.directory.glob("*.fmq"))

    def test_phase6_compatibility(self):
        self.stop()
        topic = b"\x00\x01x"
        group = b"\x00\x01g"
        # Build the original FMQ1 layout without the current C++ encoder.
        original = (disk_record(b"\x01" + topic) +
                    disk_record(b"\x02" + topic + b"\0\1Pizza") +
                    disk_record(b"\x03" + topic + group + struct.pack("!QQ", 1, 17)))
        segment = self.directory / ("0" * 20 + ".fmq")
        segment.write_bytes(original)
        self.start()
        self.assertEqual(self.request(b"\x07" + topic), b"\x00\x00\x01")
        self.assertEqual(self.request(b"\x03" + topic + struct.pack("!Q", 0)), b"\x00\0\1Pizza")
        self.assertEqual(self.request(b"\x06" + topic + group), struct.pack("!BQ", 0, 1))
        self.assertEqual(self.request(b"\x41" + topic + b"\0\2"), b"\x0a")
        self.assertEqual(self.request(b"\x42" + topic + b"\0\1Tea"), b"\x09")
        self.assertEqual(segment.read_bytes(), original)
        self.assertEqual(self.request(b"\x02" + topic + b"Tea"), struct.pack("!BQ", 0, 1))

    def test_concurrent_partition_writes(self):
        topic = b"\x00\x01x"
        self.assertEqual(self.request(b"\x41" + topic + struct.pack("!H", 3)), b"\x00")

        def publish(producer):
            partition = producer % 3
            records = []
            for sequence in range(8):
                payload = bytes([producer, sequence])
                reply = self.request(b"\x42" + topic + struct.pack("!H", partition) + payload)
                status, offset = struct.unpack("!BQ", reply)
                self.assertEqual(status, 0)
                records.append((partition, offset, payload))
            self.assertEqual(records, sorted(records))
            return records

        with ThreadPoolExecutor(max_workers=6) as pool:
            records = sorted(item for batch in pool.map(publish, range(6)) for item in batch)
        self.assertEqual([(p, i) for p, i, _ in records],
                         [(p, i) for p in range(3) for i in range(16)])
        self.stop()
        self.start()
        for partition, offset, expected in records:
            read = b"\x43" + topic + struct.pack("!HQ", partition, offset)
            self.assertEqual(self.request(read), b"\x00" + expected)

    def test_partition_recovery(self):
        topic = b"\x00\x01x"
        first = topic + b"\0\0"
        second = topic + b"\0\1"
        group = b"\x00\x01g"
        self.assertEqual(self.request(b"\x41" + topic + b"\0\3"), b"\x00")
        # A default append whose first two payload bytes look like a partition ID.
        self.assertEqual(self.request(b"\x02" + topic + b"\0\1Pizza"), struct.pack("!BQ", 0, 0))
        for i, payload in enumerate((b"Coffee", b"Tea", b"")):
            self.assertEqual(self.request(b"\x42" + second + payload), struct.pack("!BQ", 0, i))
        pizza = self.request(b"\x44" + first + group)
        coffee = self.request(b"\x44" + second + group)
        self.assertEqual(pizza[17:], b"\0\1Pizza")
        self.assertEqual(coffee[17:], b"Coffee")
        commit = b"\x45" + second + group + coffee[1:17]
        self.assertEqual(self.request(commit), struct.pack("!BQ", 0, 1))
        self.stop()
        self.start()
        self.assertEqual(self.request(b"\x07" + topic), b"\x00\x00\x03")
        self.assertEqual(self.request(b"\x46" + first + group), struct.pack("!BQ", 0, 0))
        self.assertEqual(self.request(b"\x46" + second + group), struct.pack("!BQ", 0, 1))
        self.assertEqual(self.request(commit), struct.pack("!BQ", 0, 1))
        self.assertEqual(self.request(b"\x44" + first + group)[17:], b"\0\1Pizza")
        self.assertEqual(self.request(b"\x44" + second + group)[17:], b"Tea")
        self.assertEqual(self.request(b"\x44" + second + b"\0\1b")[17:], b"Coffee")
        self.assertEqual(self.request(b"\x43" + second + struct.pack("!Q", 2)), b"\x00")
        self.assertEqual(self.request(b"\x42" + second + b"more"), struct.pack("!BQ", 0, 3))
        self.assertEqual(self.request(b"\x42" + topic + b"\0\2first"), struct.pack("!BQ", 0, 0))

    def test_invalid_partition_history(self):
        self.stop()
        segment = self.directory / ("0" * 20 + ".fmq")
        topic = b"\x00\x01x"
        create = disk_record(b"\x41" + topic + b"\0\2")
        append = disk_record(b"\x02" + topic + b"Pizza")
        commit = b"\0\1g" + struct.pack("!QQ", 1, 17)
        # Valid checksums alone cannot prove that the history makes sense.
        for history, reason in (
            (disk_record(b"\x41" + topic + b"\0\0"), b"invalid partition count"),
            (create + disk_record(b"\x42" + topic + b"\0"), b"invalid topic prefix"),
            (create + disk_record(b"\x42" + topic + b"\0\2"), b"invalid partition"),
            (create + append + disk_record(b"\x43" + topic + b"\0\2" + commit), b"invalid partition"),
            (create + append + disk_record(b"\x43" + topic + b"\0\1" + commit), b"invalid group progress"),
        ):
            segment.write_bytes(history)
            self.expect_start_failure(reason)
            self.assertEqual(segment.read_bytes(), history)

    def test_group_contention_and_recovery(self):
        self.assertEqual(self.request(b"\x01\x00\x01x"), b"\x00")
        for i in range(2):
            self.assertEqual(self.request(b"\x02\x00\x01x" + bytes([i])), struct.pack("!BQ", 0, i))
        key = b"\x00\x01x\x00\x01g"
        poll = b"\x04" + key
        commit = b"\x05" + key
        position = b"\x06" + key
        with ThreadPoolExecutor(max_workers=4) as pool:
            replies = list(pool.map(self.request, [poll] * 4))
        self.assertEqual(replies.count(b"\x07"), 3)
        first, = [reply for reply in replies if reply[0] == 0]
        self.assertEqual(first[17:], b"\x00")
        self.stop()
        self.start()
        retry = self.request(poll)
        self.assertEqual(retry[:9], struct.pack("!BQ", 0, 0))
        self.assertEqual(retry[17:], first[17:])
        self.assertNotEqual(retry[9:17], first[9:17])
        self.assertEqual(self.request(commit + first[1:17]), b"\x08")
        self.assertEqual(self.request(commit + retry[1:17]), struct.pack("!BQ", 0, 1))
        self.stop()
        self.start()
        self.assertEqual(self.request(position), struct.pack("!BQ", 0, 1))
        before = self.segments()[0].stat().st_size
        self.assertEqual(self.request(commit + retry[1:17]), struct.pack("!BQ", 0, 1))
        self.assertEqual(self.segments()[0].stat().st_size, before)
        self.assertEqual(self.request(poll)[17:], b"\x01")
        self.assertEqual(self.request(b"\x02\x00\x01xnew"), struct.pack("!BQ", 0, 2))

    def test_interrupted_commit_and_invalid_progress(self):
        self.request(b"\x01\x00\x01x")
        self.request(b"\x02\x00\x01xPizza")
        key = b"\x00\x01x\x00\x01g"
        delivery = self.request(b"\x04" + key)
        segment, = self.segments()
        original = segment.read_bytes()
        hidden = segment.rename(segment.with_suffix(".hidden"))
        self.assertEqual(self.request(b"\x05" + key + delivery[1:17]), b"\x06")
        self.assertEqual(self.request(b"\x06" + key), struct.pack("!BQ", 0, 0))
        self.stop()
        hidden.rename(segment)

        def progress_record(next_offset):
            body = b"\x03" + key + struct.pack("!Q", next_offset) + delivery[9:17]
            return disk_record(body)

        segment.write_bytes(original + progress_record(1)[:-1])
        self.start()
        self.assertEqual(segment.read_bytes(), original)
        self.assertEqual(self.request(b"\x04" + key)[17:], b"Pizza")
        self.stop()
        segment.write_bytes(original + progress_record(2))
        self.expect_start_failure(b"invalid group progress")

    def test_stop_signals(self):
        for signal in (15, 2):
            server = subprocess.Popen([EXECUTABLE, "serve", "0"], stdout=subprocess.PIPE)
            self.addCleanup(server.stdout.close)
            server.stdout.readline()
            server.send_signal(signal)
            self.assertEqual(server.wait(timeout=5), 0)

    def test_kill_restart_and_exclusive_writer(self):
        self.expect_start_failure(b"lock data directory")
        self.assertEqual(self.request(b"\x01\x00\x01a"), b"\x00")
        self.assertEqual(self.request(b"\x01\x00\x01b"), b"\x00")
        self.assertEqual(self.request(b"\x02\x00\x01a"), struct.pack("!BQ", 0, 0))
        self.assertEqual(self.request(b"\x02\x00\x01aP\0zza"), struct.pack("!BQ", 0, 1))
        self.stop()
        self.start()
        self.assertEqual(self.request(b"\x01\x00\x01b"), b"\x01")
        self.assertEqual(self.request(b"\x03\x00\x01b" + struct.pack("!Q", 0)), b"\x02")
        self.assertEqual(self.request(b"\x03\x00\x01a" + struct.pack("!Q", 0)), b"\x00")
        self.assertEqual(self.request(b"\x03\x00\x01a" + struct.pack("!Q", 1)), b"\x00P\0zza")
        self.assertEqual(self.request(b"\x02\x00\x01aagain"), struct.pack("!BQ", 0, 2))
        self.assertEqual(self.request(b"\x02\x00\x01bfirst"), struct.pack("!BQ", 0, 0))

    def test_rollover_and_damage_in_an_older_segment(self):
        self.assertEqual(self.request(b"\x01\x00\x01x"), b"\x00")
        for i in range(2):
            payload = bytes([i]) * (MAX_BODY - 4)
            self.assertEqual(self.request(b"\x02\x00\x01x" + payload), struct.pack("!BQ", 0, i))
        self.stop()
        older, newer = self.segments()
        self.assertEqual(int(newer.stem), older.stat().st_size)
        self.start()
        for i in range(2):
            record = self.request(b"\x03\x00\x01x" + struct.pack("!Q", i))
            self.assertEqual(record, b"\x00" + bytes([i]) * (MAX_BODY - 4))
        self.stop()
        with older.open("r+b") as stream:
            stream.truncate(older.stat().st_size - 1)
        self.expect_start_failure(b"incomplete older segment")

    def test_torn_tail_preserves_complete_records(self):
        self.assertEqual(self.request(b"\x01\x00\x01x"), b"\x00")
        self.assertEqual(self.request(b"\x02\x00\x01xPizza"), struct.pack("!BQ", 0, 0))
        self.stop()
        segment, = self.segments()
        intact = segment.read_bytes()
        body = b"\x02\x00\x01xBurger"
        record = disk_record(body)
        for partial in (record[:7], record[:-1]):
            segment.write_bytes(intact + partial)
            self.start()
            self.assertEqual(segment.read_bytes(), intact)
            self.assertEqual(self.request(b"\x03\x00\x01x" + struct.pack("!Q", 0)), b"\x00Pizza")
            self.stop()
        self.start()
        self.assertEqual(self.request(body), struct.pack("!BQ", 0, 1))
        self.assertEqual(segment.read_bytes(), intact + record)

    def test_complete_corruption_is_preserved_for_inspection(self):
        self.assertEqual(self.request(b"\x01\x00\x01x"), b"\x00")
        self.assertEqual(self.request(b"\x02\x00\x01xPizza"), struct.pack("!BQ", 0, 0))
        segment, = self.segments()
        original = segment.read_bytes()
        segment.write_bytes(original[:-1] + b"X")
        self.assertEqual(self.request(b"\x03\x00\x01x" + struct.pack("!Q", 0)), b"\x06")
        self.stop()
        for index in (7, -1):
            damaged = bytearray(original)
            damaged[index] ^= 1
            segment.write_bytes(damaged)
            self.expect_start_failure(b"checksum mismatch")
            self.assertEqual(segment.read_bytes(), damaged)

    def test_failed_write_requires_recovery(self):
        self.assertEqual(self.request(b"\x01\x00\x01x"), b"\x00")
        segment, = self.segments()
        hidden = segment.rename(segment.with_suffix(".hidden"))
        self.assertEqual(self.request(b"\x02\x00\x01xfailed"), b"\x06")
        hidden.rename(segment)
        self.assertEqual(self.request(b"\x02\x00\x01xretry"), b"\x06")
        self.assertEqual(self.request(b"\x01\x00\x01y"), b"\x06")
        self.assertEqual(self.request(b"\x03\x00\x01y" + struct.pack("!Q", 0)), b"\x03")
        self.assertEqual(self.request(b"\x03\x00\x01x" + struct.pack("!Q", 0)), b"\x02")
        self.stop()
        self.start()
        self.assertEqual(self.request(b"\x02\x00\x01xok"), struct.pack("!BQ", 0, 0))


if __name__ == "__main__":
    unittest.main()
