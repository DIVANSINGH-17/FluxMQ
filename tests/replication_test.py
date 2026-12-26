"""Two real persistent brokers, with a controllable TCP relay for lost replies."""

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import zlib

from wire import MAX_BODY, disk_record, frame, receive_frame


EXECUTABLE = sys.argv.pop(1)
TOPIC = b"\x00\x06orders"
APPEND = b"\x02" + TOPIC
SYNC = b"\x08" + TOPIC
PROMOTE = b"\x0b" + TOPIC
ROLE = b"\x0c" + TOPIC
COPY = b"\x0a" + TOPIC
BEHIND, READY, LEADER = 0, 1, 2


def position(*records):
    crc = 0
    for record in records:
        crc = zlib.crc32(frame(record), crc)
    return struct.pack("!QI", len(records), crc)


def probe(*records, term=1):
    """The leader sends its own position with every probe."""
    return b"\x09" + TOPIC + struct.pack("!Q", term) + position(*records)


def copy(before, payload, term=1):
    return COPY + struct.pack("!Q", term) + position(*before) + payload


def stale(term):
    return struct.pack("!BQ", 16, term)


def ok(offset):
    return struct.pack("!BQ", 0, offset)


def synced(follower_next, leader_next=None):
    return struct.pack("!BQQ", 0, follower_next,
                       follower_next if leader_next is None else leader_next)


def request(port, body):
    with socket.create_connection(("127.0.0.1", port), timeout=5) as client:
        client.sendall(frame(body))
        return receive_frame(client)


def read(port, offset):
    return request(port, b"\x03" + TOPIC + struct.pack("!Q", offset))


class Relay:
    """Forward peer frames to a follower. A hook may replace any single exchange.

    hook(copy_index, body, forward) returns the reply, or None to cut the link.
    copy_index counts copy requests from zero and is None for a probe.
    """

    def __init__(self, follower, hook):
        self.follower, self.hook = follower, hook
        self.connections = self.copies = 0
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.port = self.listener.getsockname()[1]
        threading.Thread(target=self.accept, daemon=True).start()

    def accept(self):
        while True:
            try:
                peer, _ = self.listener.accept()
            except OSError:
                return
            self.connections += 1
            threading.Thread(target=self.serve, args=(peer,), daemon=True).start()

    def serve(self, peer):
        with peer:
            try:
                while True:
                    body = receive_frame(peer)
                    index = None
                    if body.startswith(COPY):
                        index, self.copies = self.copies, self.copies + 1
                    reply = self.hook(index, body, lambda: request(self.follower, body))
                    if reply is None:
                        return
                    peer.sendall(frame(reply))
            except (EOFError, OSError):
                return


class Cluster(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.processes = {}

    def start(self, role, peer=None, port=0):
        command = [EXECUTABLE, "serve", str(port), "--data-dir", str(self.root / role),
                   "--" + role, "orders"]
        if peer is not None:
            command.append(str(peer))
        process = subprocess.Popen(command, stdout=subprocess.PIPE)
        self.addCleanup(self.stop, process)
        greeting = process.stdout.readline()
        self.assertTrue(greeting.startswith(b"Listening on 127.0.0.1:"), greeting)
        bound = int(greeting.split(b":")[1])
        self.processes[bound] = process
        return bound

    @staticmethod
    def stop(process):
        if process.poll() is None:
            process.kill()
            process.wait(timeout=5)
        process.stdout.close()

    def cli(self, port, command, *args, error=False):
        result = subprocess.run([EXECUTABLE, command, str(port), "orders", *args],
                                capture_output=True, timeout=6)
        self.assertEqual(result.returncode, int(error), result.stderr)
        return result.stderr if error else result.stdout

    def seed(self, role, *records):
        directory = self.root / role
        directory.mkdir(parents=True)
        history = disk_record(b"\x01" + TOPIC) + b"".join(disk_record(APPEND + r) for r in records)
        (directory / ("0" * 20 + ".fmq")).write_bytes(history)

    def files(self, role):
        return {path.name: path.read_bytes() for path in (self.root / role).glob("*.fmq")}

    def assert_records(self, port, records):
        for offset, payload in enumerate(records):
            self.assertEqual(read(port, offset), b"\0" + payload)
        self.assertEqual(read(port, len(records)), b"\x02")


class ReplicationTest(Cluster):
    def test_roles_and_process_restarts(self):
        follower = self.start("follower")
        leader = self.start("leader", follower)
        self.assertEqual(self.cli(leader, "append", "Pizza"), b"0\n")
        self.assertEqual(self.cli(follower, "read", "0"), b"record: Pizza\n")
        self.assertIn(b"leader", self.cli(follower, "append", "bad", error=True))
        self.assertEqual(request(leader, b"\x42" + TOPIC + b"\0\1bad"), b"\x09")
        self.assertEqual(request(leader, b"\x02\0\1xother"), b"\x03")
        self.assertEqual(request(leader, copy([], b"bad")), b"\x0b")
        for code in (1, 4, 5, 6, 8):
            self.assertEqual(request(follower, bytes([code]) + TOPIC), b"\x0b")

        group = TOPIC + b"\0\1g"
        order = request(leader, b"\x04" + group)
        self.assertEqual(request(leader, b"\x05" + group + order[1:17]), ok(1))
        self.stop(self.processes[leader])
        self.assertEqual(read(follower, 0), b"\0Pizza")
        self.assertEqual(request(follower, APPEND + b"bad"), b"\x0b")
        self.stop(self.processes[follower])
        follower = self.start("follower")
        leader = self.start("leader", follower)
        self.assertEqual(request(leader, b"\x06" + group), ok(1))
        self.assertEqual(self.cli(leader, "sync"), b"synced, next offset: 1\n")
        self.assertEqual(request(leader, APPEND), ok(1))
        self.assertEqual(request(leader, APPEND + b"a\0b"), ok(2))
        for node in (leader, follower):
            self.assertEqual(read(node, 0), b"\0Pizza")
            self.assertEqual(read(node, 1), b"\0")
            self.assertEqual(read(node, 2), b"\0a\0b")

    def test_disconnected_before_append(self):
        follower = self.start("follower")
        leader = self.start("leader", follower)
        self.assertEqual(request(leader, APPEND + b"Pizza"), ok(0))
        self.stop(self.processes[follower])
        self.assertEqual(request(leader, APPEND + b"rejected"), b"\x0c")
        self.assertEqual(read(leader, 1), b"\x02")
        self.start("follower", port=follower)
        self.assertEqual(request(leader, APPEND + b"Tea"), ok(1))
        self.assertEqual(read(follower, 1), b"\0Tea")

    def test_connection_is_reused_and_replaced(self):
        follower = self.start("follower")
        cut = threading.Event()

        def hook(index, body, forward):
            if cut.is_set():  # Like a follower that closed an idle connection.
                cut.clear()
                return None
            return forward()
        relay = Relay(follower, hook)
        leader = self.start("leader", relay.port)
        for i in range(20):
            self.assertEqual(request(leader, APPEND + b"%d" % i), ok(i))
        self.assertEqual(relay.connections, 1)
        cut.set()
        self.assertEqual(request(leader, APPEND + b"after"), ok(20))
        self.assertEqual(relay.connections, 2)
        self.assert_records(follower, [b"%d" % i for i in range(20)] + [b"after"])

    def test_late_reply_is_never_read_as_the_next_answer(self):
        follower = self.start("follower")

        def slow_once(index, body, forward):
            reply = forward()
            if index == 0:
                time.sleep(2.3)  # Longer than the peer timeout.
            return reply
        relay = Relay(follower, slow_once)
        leader = self.start("leader", relay.port)
        self.assertEqual(request(leader, APPEND + b"Pizza"), b"\x0e")
        time.sleep(0.5)
        self.assertEqual(request(leader, APPEND + b"Tea"), ok(1))
        self.assertEqual(relay.connections, 2)
        self.assert_records(follower, [b"Pizza", b"Tea"])

    def test_silent_peer_before_append(self):
        with socket.socket() as silent:
            silent.bind(("127.0.0.1", 0))
            silent.listen()
            leader = self.start("leader", silent.getsockname()[1])
            self.assertEqual(request(leader, APPEND + b"Pizza"), b"\x0c")
            self.assertEqual(read(leader, 0), b"\x02")

    def test_follower_storage_error(self):
        follower = self.start("follower")
        leader = self.start("leader", follower)
        # Use only this test's temporary directory. Hide the segment between
        # startup and the next write so the follower cannot persist the copy.
        segment, = (self.root / "follower").glob("*.fmq")
        hidden = segment.rename(segment.with_suffix(".hidden"))
        error = self.cli(leader, "append", "Pizza", error=True)
        self.assertIn(b"stored on leader", error)
        self.assertIn(b"Repeating append may duplicate", error)
        self.assertEqual(read(leader, 0), b"\0Pizza")
        self.assertEqual(read(follower, 0), b"\x02")
        self.stop(self.processes[follower])
        hidden.rename(segment)
        self.start("follower", port=follower)
        self.assertEqual(request(leader, SYNC), synced(1))
        self.assertEqual(read(follower, 0), b"\0Pizza")

    def test_leader_storage_error(self):
        for role in ("leader", "follower"):
            self.seed(role, b"Pizza")
        follower = self.start("follower")
        leader = self.start("leader", follower)
        segment, = (self.root / "leader").glob("*.fmq")
        hidden = segment.rename(segment.with_suffix(".hidden"))
        for _ in range(2):  # Writes stay blocked until a restart.
            self.assertEqual(request(leader, APPEND + b"Tea"), b"\x06")
        # The failed record was neither sent nor counted in the leader's position.
        self.assertEqual(read(follower, 1), b"\x02")
        self.assertEqual(request(leader, SYNC), synced(1))
        self.stop(self.processes[leader])
        hidden.rename(segment)
        leader = self.start("leader", follower)
        self.assertEqual(request(leader, APPEND + b"Tea"), ok(1))
        self.assertEqual(read(follower, 1), b"\0Tea")

    def test_invalid_configuration(self):
        directory = self.root / "leader"
        command = [EXECUTABLE, "serve", "0", "--data-dir", str(directory)]
        for args in (["--leader", "orders", "0"], ["--leader", "orders", "65536"],
                     ["--follower", ""]):
            result = subprocess.run(command + args, capture_output=True, timeout=5)
            self.assertNotEqual(result.returncode, 0)
        directory.mkdir(exist_ok=True)
        multi = disk_record(b"\x41" + TOPIC + b"\0\2")
        segment = directory / ("0" * 20 + ".fmq")
        segment.write_bytes(multi)
        result = subprocess.run(command + ["--follower", "orders"], capture_output=True, timeout=5)
        self.assertIn(b"different partition count", result.stderr)
        self.assertEqual(segment.read_bytes(), multi)

    def interrupt_copy(self, save, bad_reply=False):
        follower = self.start("follower")
        with socket.socket() as relay:
            relay.bind(("127.0.0.1", 0))
            relay.listen()
            relay.settimeout(5)
            leader = self.start("leader", relay.getsockname()[1])
            with socket.create_connection(("127.0.0.1", leader), timeout=5) as producer:
                producer.sendall(frame(APPEND + b"Pizza"))
                peer, _ = relay.accept()  # The probe and the copy share one connection.
                with peer:
                    peer.settimeout(5)
                    self.assertEqual(receive_frame(peer), probe())
                    peer.sendall(frame(request(follower, probe())))
                    body = receive_frame(peer)
                    self.assertEqual(body, copy([], b"Pizza"))
                    # The leader exposes its durable local tail even before confirmation.
                    self.assertEqual(read(leader, 0), b"\0Pizza")
                    self.assertEqual(read(follower, 0), b"\x02")
                    if save:
                        self.assertEqual(request(follower, body), b"\0" + position(b"Pizza"))
                    if bad_reply:
                        peer.sendall(frame(b"\0" + position(b"wrong")))
                self.assertEqual(receive_frame(producer), b"\x0e")
        self.stop(self.processes[leader])
        leader = self.start("leader", follower)
        if not save:
            self.assertEqual(request(leader, APPEND + b"blocked"), b"\x0f")
        self.assertEqual(request(leader, SYNC), synced(1))
        self.assertEqual(request(leader, SYNC), synced(1))
        self.assertEqual(request(leader, APPEND + b"Tea"), ok(1))
        for node in (leader, follower):
            self.assertEqual(read(node, 0), b"\0Pizza")
            self.assertEqual(read(node, 1), b"\0Tea")
            self.assertEqual(read(node, 2), b"\x02")

    def test_copy_lost_before_follower_write(self):
        self.interrupt_copy(save=False)

    def test_reply_lost_after_follower_write(self):
        self.interrupt_copy(save=True)

    def test_mismatched_confirmation(self):
        self.interrupt_copy(save=True, bad_reply=True)

    def test_peer_retry_and_conflicts(self):
        follower = self.start("follower")
        flagged = b"\x4a" + TOPIC + b"\0\0" + copy([], b"")[len(COPY):]
        for bad in (COPY + b"x" * 19, probe()[:-1], probe() + b"x", flagged):
            self.assertEqual(request(follower, bad), b"\x05")
        self.assertEqual(request(follower, copy([b"missing"], b"Tea")), b"\x0d")
        for _ in range(2):
            self.assertEqual(request(follower, copy([], b"Pizza")), b"\0" + position(b"Pizza"))
        self.assertEqual(request(follower, copy([], b"Coffee")), b"\x0d")
        self.assertEqual(read(follower, 1), b"\x02")
        leader = self.start("leader", follower)
        self.assertEqual(request(leader, SYNC), b"\x0d")  # Follower ahead.
        self.assertEqual(read(leader, 0), b"\x02")

    def test_different_histories_with_same_size(self):
        self.seed("leader", b"A", b"BC")
        self.seed("follower", b"AB", b"C")
        follower = self.start("follower")
        leader = self.start("leader", follower)
        self.assertEqual(request(leader, SYNC), b"\x0d")
        self.assertEqual(request(leader, APPEND + b"new"), b"\x0d")
        self.assertEqual(read(leader, 0), b"\0A")
        self.assertEqual(read(follower, 0), b"\0AB")

    def test_concurrent_appends_and_max_record(self):
        follower = self.start("follower")
        leader = self.start("leader", follower)

        def publish(i):
            payload = bytes([i, 0, 255])
            status, offset = struct.unpack("!BQ", request(leader, APPEND + payload))
            self.assertEqual(status, 0)
            return offset, payload

        with ThreadPoolExecutor(max_workers=6) as pool:
            records = sorted(pool.map(publish, range(30)))
        self.assertEqual([offset for offset, _ in records], list(range(30)))
        for offset, payload in records:
            for node in (leader, follower):
                self.assertEqual(read(node, offset), b"\0" + payload)
        large = b"x" * (MAX_BODY - len(APPEND))
        self.assertEqual(request(leader, APPEND + large), ok(30))
        self.assertEqual(read(follower, 30), b"\0" + large)


class CatchUpTest(Cluster):
    RECORDS = [b"Pizza", b"", b"a\0b", b"Tea", b"Burger", b"Juice", b"Cake", b"Soup"]

    def finish(self, leader):
        """Repeat bounded steps the way the CLI does. Return the final reply."""
        previous = -1
        while True:
            reply = request(leader, SYNC)
            self.assertEqual((len(reply), reply[0]), (17, 0), reply)
            follower_next, leader_next = struct.unpack("!QQ", reply[1:])
            if follower_next == leader_next:
                return reply
            self.assertGreater(follower_next, previous)
            previous = follower_next

    def test_replacement_follower(self):
        """The follower loses its disk. Records span several segment files."""
        follower = self.start("follower")
        leader = self.start("leader", follower)
        large = [bytes([i]) * (MAX_BODY - len(APPEND)) for i in range(3)]
        records = self.RECORDS + large + [b"last"]
        for offset, payload in enumerate(records):
            self.assertEqual(request(leader, APPEND + payload), ok(offset))
        group = TOPIC + b"\0\1g"
        order = request(leader, b"\x04" + group)
        self.assertEqual(request(leader, b"\x05" + group + order[1:17]), ok(1))
        self.stop(self.processes[follower])
        (self.root / "follower").rename(self.root / "lost")
        self.start("follower", port=follower)
        self.assertGreater(len(self.files("leader")), 1)

        self.assertIn(b"record not stored", self.cli(leader, "append", "early", error=True))
        self.assertEqual(read(leader, len(records)), b"\x02")
        self.assertTrue(self.cli(leader, "sync").endswith(b"synced, next offset: 12\n"))
        self.assertEqual(request(leader, SYNC), synced(12))
        self.assertEqual(request(leader, APPEND + b"after"), ok(12))
        self.assertEqual(request(leader, b"\x06" + group), ok(1))
        for port in (leader, follower):
            self.stop(self.processes[port])
        follower = self.start("follower")
        leader = self.start("leader", follower)
        self.assertEqual(request(leader, SYNC), synced(13))
        for node in (leader, follower):
            self.assert_records(node, records + [b"after"])

    def test_thousand_orders_keep_existing_prefix(self):
        records = [b"Order %d" % i for i in range(1, 1001)]
        self.seed("leader", *records)
        self.seed("follower", *records[:400])
        before, = self.files("follower").values()
        relay = Relay(self.start("follower"), lambda index, body, forward: forward())
        leader = self.start("leader", relay.port)
        self.assertEqual(self.finish(leader), synced(1000))
        self.assertEqual(relay.copies, 600)
        after, = self.files("follower").values()
        self.assertTrue(after.startswith(before))
        self.assertEqual(after, *self.files("leader").values())

    def test_unsafe_histories_stay_untouched(self):
        root = self.root
        cases = {
            "different first record": ([b"A", b"B", b"C"], [b"X"]),
            "different later record": ([b"A", b"B", b"C", b"D"], [b"A", b"X"]),
            "different boundaries": ([b"A", b"BC", b"D"], [b"AB"]),
            "follower ahead": ([b"A"], [b"A", b"B", b"C"]),
            "leader lost its log": ([], [b"A", b"B"]),
        }
        for name, (ours, theirs) in cases.items():
            with self.subTest(name):
                self.root = root / name
                self.seed("leader", *ours)
                self.seed("follower", *theirs)
                before = self.files("leader"), self.files("follower")
                leader = self.start("leader", self.start("follower"))
                self.assertEqual(request(leader, SYNC), b"\x0d")
                self.assertEqual(request(leader, APPEND + b"new"), b"\x0d")
                self.assertIn(b"inspect both logs", self.cli(leader, "sync", error=True))
                self.assertEqual((self.files("leader"), self.files("follower")), before)

    def interrupt(self, hook, expected):
        """Run one catch-up that fails at copy 3. Return after the failure."""
        self.seed("leader", *self.RECORDS)
        self.follower = self.start("follower")
        self.relay = Relay(self.follower, lambda index, body, forward:
                           hook(forward) if index == 3 else forward())
        self.leader = self.start("leader", self.relay.port)
        if expected is None:
            with self.assertRaises((EOFError, ConnectionError)):
                request(self.leader, SYNC)
        else:
            self.assertEqual(request(self.leader, SYNC), expected)
        self.assertEqual(self.relay.copies, 4)  # Nothing is sent after a failure.

    def resume(self, already_copied):
        """Restart both brokers, then finish without duplicates or gaps."""
        for process in self.processes.values():
            self.stop(process)
        follower = self.start("follower")
        self.assert_records(follower, self.RECORDS[:already_copied])
        relay = Relay(follower, lambda index, body, forward: forward())
        leader = self.start("leader", relay.port)
        self.assertEqual(request(leader, APPEND + b"early"), b"\x0f")
        self.assertEqual(self.finish(leader), synced(8))
        self.assertEqual(relay.copies, 8 - already_copied)
        self.assertEqual(request(leader, APPEND + b"new"), ok(8))
        for node in (leader, follower):
            self.assert_records(node, self.RECORDS + [b"new"])

    def test_link_cut_before_follower_write(self):
        self.interrupt(lambda forward: None, b"\x0c")
        self.resume(3)

    def test_link_cut_after_follower_write(self):
        def save_then_cut(forward):
            forward()
        self.interrupt(save_then_cut, b"\x0c")
        self.resume(4)

    def test_follower_killed(self):
        self.interrupt(lambda forward: self.stop(self.processes[self.follower]), b"\x0c")
        self.resume(3)

    def test_leader_killed(self):
        self.interrupt(lambda forward: self.stop(self.processes[self.leader]), None)
        self.resume(3)

    def test_wrong_confirmation(self):
        def lie(forward):
            forward()
            return b"\0" + position(b"wrong")
        self.interrupt(lie, b"\x0d")
        self.resume(4)

    def test_follower_storage_error(self):
        def hide_segment(forward):
            segment, = (self.root / "follower").glob("*.fmq")
            self.hidden = segment, segment.rename(segment.with_suffix(".hidden"))
            return forward()
        self.interrupt(hide_segment, b"\x0c")
        # The follower must not claim a record that its disk refused.
        self.assertEqual(request(self.follower, probe(*self.RECORDS)), b"\0" + position(*self.RECORDS[:3]))
        self.assertEqual(request(self.leader, SYNC), b"\x0c")
        segment, hidden = self.hidden
        hidden.rename(segment)
        self.resume(3)

    def slow_pair(self):
        self.seed("leader", *self.RECORDS)
        follower = self.start("follower")

        def slow(index, body, forward):
            if index is not None:
                time.sleep(0.2)
            return forward()
        relay = Relay(follower, slow)
        return follower, relay, self.start("leader", relay.port)

    def test_steps_are_bounded(self):
        follower, relay, leader = self.slow_pair()
        reply = request(leader, SYNC)
        follower_next, leader_next = struct.unpack("!xQQ", reply)
        self.assertEqual(leader_next, 8)
        self.assertTrue(0 < follower_next < 8, follower_next)
        self.assertEqual((relay.connections, relay.copies), (1, follower_next))
        # Between steps producers are refused and both logs stay readable.
        self.assertEqual(request(leader, APPEND + b"early"), b"\x0f")
        self.assertEqual(read(leader, 7), b"\0Soup")
        self.assert_records(follower, self.RECORDS[:follower_next])
        self.assertEqual(self.finish(leader), synced(8))
        self.assertEqual(relay.copies, 8)
        self.assertEqual(request(leader, APPEND + b"new"), ok(8))

    def test_cli_reports_progress(self):
        follower, _, leader = self.slow_pair()
        lines = self.cli(leader, "sync").splitlines()
        self.assertGreater(len(lines), 1)
        for line in lines[:-1]:
            self.assertRegex(line, rb"^catching up, follower has [1-7] of 8 records$")
        self.assertEqual(lines[-1], b"synced, next offset: 8")
        self.assert_records(follower, self.RECORDS)

    def test_reads_continue_while_a_copy_waits(self):
        self.seed("leader", *self.RECORDS)
        follower = self.start("follower")
        waiting, release = threading.Event(), threading.Event()

        def hold(index, body, forward):
            if index == 2:
                waiting.set()
                release.wait(1.5)
            return forward()
        leader = self.start("leader", Relay(follower, hold).port)
        with ThreadPoolExecutor(max_workers=1) as pool:
            result = pool.submit(self.finish, leader)
            self.assertTrue(waiting.wait(5))
            self.assert_records(leader, self.RECORDS)
            self.assert_records(follower, self.RECORDS[:2])
            self.assertFalse(result.done())
            release.set()
            self.assertEqual(result.result(), synced(8))

    def test_late_copy_cannot_rewrite_history(self):
        self.seed("leader", *self.RECORDS)
        follower = self.start("follower")
        leader = self.start("leader", follower)
        self.assertEqual(self.finish(leader), synced(8))
        before = self.files("follower")
        # A delayed duplicate from an abandoned connection arrives afterwards.
        self.assertEqual(request(follower, copy([], b"Pizza")), b"\x0d")
        last = copy(self.RECORDS[:7], b"Soup")
        self.assertEqual(request(follower, last), b"\0" + position(*self.RECORDS))
        self.assertEqual(self.files("follower"), before)

    def test_producers_and_operators_together(self):
        history = [b"Order %d" % i for i in range(300)]
        self.seed("leader", *history)
        follower = self.start("follower")
        leader = self.start("leader", follower)

        def publish(i):
            deadline = time.monotonic() + 20
            while time.monotonic() < deadline:
                reply = request(leader, APPEND + b"new %d" % i)
                if reply[0] == 0:
                    return struct.unpack("!xQ", reply)[0], b"new %d" % i
                self.assertEqual(reply, b"\x0f")
                time.sleep(0.01)
            self.fail("writes never resumed")

        with ThreadPoolExecutor(max_workers=4) as pool:
            producers = [pool.submit(publish, i) for i in range(20)]
            with ThreadPoolExecutor(max_workers=2) as operators:
                for reply in operators.map(self.finish, [leader] * 2):
                    self.assertEqual(reply[0], 0)
            added = sorted(p.result() for p in producers)
        self.assertEqual([offset for offset, _ in added], list(range(300, 320)))
        for node in (leader, follower):
            self.assert_records(node, history + [payload for _, payload in added])


class FailoverTest(Cluster):
    ORDERS = [b"Pizza", b"", b"a\0b"]

    def start_in(self, name, role, peer=None, port=0):
        """Run any role on a named directory. The base class ties the two together."""
        command = [EXECUTABLE, "serve", str(port), "--data-dir", str(self.root / name),
                   "--" + role, "orders"] + ([str(peer)] if peer else [])
        process = subprocess.Popen(command, stdout=subprocess.PIPE)
        self.addCleanup(self.stop, process)
        greeting = process.stdout.readline()
        self.assertTrue(greeting.startswith(b"Listening on 127.0.0.1:"), greeting)
        bound = int(greeting.split(b":")[1])
        self.processes[bound] = process
        return bound

    def pair(self, *records):
        """Aman leads term 1, Rahul follows and holds every record."""
        rahul = self.start_in("rahul", "follower")
        aman = self.start_in("aman", "leader", rahul)
        self.assertEqual(request(aman, SYNC), synced(0))
        for offset, payload in enumerate(records):
            self.assertEqual(request(aman, APPEND + payload), ok(offset))
        return aman, rahul

    def promote(self, port, peer):
        return request(port, PROMOTE + struct.pack("!H", peer))

    def assert_role(self, port, role, term, following, peer=0):
        self.assertEqual(struct.unpack("!BBQQH", request(port, ROLE)),
                         (0, role, term, following, peer))

    def refused_start(self, name, *args):
        result = subprocess.run([EXECUTABLE, "serve", "0", "--data-dir", str(self.root / name), *args],
                                capture_output=True, timeout=5)
        self.assertEqual(result.returncode, 1, result.stdout)
        return result.stderr

    def test_leader_killed_and_returns(self):
        aman, rahul = self.pair(*self.ORDERS)
        self.assert_role(aman, LEADER, 1, 3, rahul)
        self.assert_role(rahul, READY, 1, 3)
        self.stop(self.processes[aman])
        self.assertEqual(request(rahul, APPEND + b"early"), b"\x0b")
        self.assertEqual(self.promote(rahul, aman), ok(2))
        self.assert_role(rahul, LEADER, 2, 3, aman)
        self.assert_records(rahul, self.ORDERS)
        # Success still means two copies, so a lone new leader accepts nothing.
        self.assertEqual(request(rahul, APPEND + b"alone"), b"\x0c")

        # The old leader returns with its original command and still believes it leads.
        self.start_in("aman", "leader", rahul, port=aman)
        self.assert_role(aman, LEADER, 1, 3, rahul)
        self.assertEqual(request(aman, APPEND + b"split"), b"\x10")
        self.assertEqual(request(aman, APPEND + b"split"), b"\x0b")
        self.assertEqual(request(aman, SYNC), b"\x0b")
        self.assert_role(aman, BEHIND, 2, 3)
        self.assertEqual(request(rahul, APPEND + b"Tea"), ok(3))
        self.assert_role(aman, READY, 2, 4)

        # Both decisions survive restarts. A flag cannot undo the promotion.
        for port in (aman, rahul):
            self.stop(self.processes[port])
        self.assertIn(b"follower in term 2", self.refused_start("aman", "--leader", "orders", str(rahul)))
        self.start_in("aman", "follower", port=aman)
        self.start_in("rahul", "leader", aman, port=rahul)
        self.assertEqual(request(rahul, APPEND + b"Cake"), ok(4))
        for node in (aman, rahul):
            self.assert_records(node, self.ORDERS + [b"Tea", b"Cake"])

    def test_planned_handover_and_back(self):
        aman, rahul = self.pair(b"Pizza")
        self.assertEqual(self.promote(rahul, aman), ok(2))
        # The new leader's first contact demotes the old one without a restart.
        self.assertEqual(request(rahul, APPEND + b"Tea"), ok(1))
        self.assert_role(aman, READY, 2, 2)
        self.assertEqual(request(aman, APPEND + b"old"), b"\x0b")
        self.assertEqual(self.promote(aman, rahul), ok(3))
        self.assertEqual(request(aman, APPEND + b"Cake"), ok(2))
        self.assert_role(rahul, READY, 3, 3)
        for node in (aman, rahul):
            self.assert_records(node, [b"Pizza", b"Tea", b"Cake"])

    def test_incomplete_follower_cannot_lead(self):
        records = [b"Order %d" % i for i in range(8)]
        self.seed("aman", *records)
        rahul = self.start_in("rahul", "follower")
        self.assert_role(rahul, BEHIND, 0, 0)
        self.assertEqual(self.promote(rahul, 1), b"\x0f")  # Never met a leader.
        relay = Relay(rahul, lambda index, body, forward: None if index == 5 else forward())
        aman = self.start_in("aman", "leader", relay.port)
        self.assertEqual(request(aman, SYNC), b"\x0c")
        self.stop(self.processes[aman])
        self.assert_role(rahul, BEHIND, 1, 5)
        self.assertEqual(self.promote(rahul, aman), b"\x0f")
        self.stop(self.processes[rahul])
        self.start_in("rahul", "follower", port=rahul)
        self.assertIn(b"may lack confirmed records", self.cli(rahul, "promote", str(aman), error=True))
        self.start_in("aman", "leader", rahul, port=aman)
        self.assertEqual(request(aman, SYNC), synced(8))
        self.stop(self.processes[rahul])
        self.start_in("rahul", "follower", port=rahul)
        self.assert_role(rahul, READY, 1, 8)
        self.assertEqual(self.promote(rahul, aman), ok(2))

    def test_slow_last_copy_still_marks_follower_ready(self):
        """The time limit expires during the final record of a catch-up."""
        self.seed("aman", b"Pizza")
        rahul = self.start_in("rahul", "follower")

        def slow(index, body, forward):
            if index is not None:
                time.sleep(0.7)
            return forward()
        aman = self.start_in("aman", "leader", Relay(rahul, slow).port)
        self.assertEqual(request(aman, SYNC), synced(1))
        self.assert_role(rahul, READY, 1, 1)

    def test_leader_loses_its_disk(self):
        aman, rahul = self.pair(*self.ORDERS)
        self.stop(self.processes[aman])
        (self.root / "aman").rename(self.root / "lost")
        self.start_in("aman", "leader", rahul, port=aman)
        # An empty leader must not overwrite or disqualify the only full copy.
        self.assertEqual(request(aman, SYNC), b"\x0d")
        self.assert_role(rahul, READY, 1, 3)
        self.assertEqual(self.promote(rahul, aman), ok(2))
        self.assertEqual(request(rahul, SYNC), synced(3))
        self.assert_role(aman, READY, 2, 3)
        for node in (aman, rahul):
            self.assert_records(node, self.ORDERS)

    def test_unconfirmed_tail_on_old_leader(self):
        rahul = self.start_in("rahul", "follower")
        relay = Relay(rahul, lambda index, body, forward: None if index == 1 else forward())
        aman = self.start_in("aman", "leader", relay.port)
        self.assertEqual(request(aman, APPEND + b"Pizza"), ok(0))
        self.assertEqual(request(aman, APPEND + b"unconfirmed"), b"\x0e")
        self.stop(self.processes[aman])
        self.assertEqual(self.promote(rahul, aman), ok(2))
        self.start_in("aman", "follower", port=aman)
        before = self.files("aman"), self.files("rahul")
        for body in (SYNC, APPEND + b"Tea"):
            self.assertEqual(request(rahul, body), b"\x0d")
        self.assertEqual((self.files("aman"), self.files("rahul")), before)
        # The documented repair: set the old log aside and copy from the leader.
        self.stop(self.processes[aman])
        (self.root / "aman").rename(self.root / "aside")
        self.start_in("aman", "follower", port=aman)
        self.assertEqual(request(rahul, SYNC), synced(1))
        self.assertEqual(request(rahul, APPEND + b"Tea"), ok(1))
        for node in (aman, rahul):
            self.assert_records(node, [b"Pizza", b"Tea"])

    def test_promotion_between_check_and_copy(self):
        rahul = self.start_in("rahul", "follower")

        def promote_first(index, body, forward):
            if index == 1:
                self.assertEqual(self.promote(rahul, 1), ok(2))
            return forward()
        aman = self.start_in("aman", "leader", Relay(rahul, promote_first).port)
        self.assertEqual(request(aman, APPEND + b"Pizza"), ok(0))
        self.assertIn(b"newer leader", self.cli(aman, "append", "late", error=True))
        self.assert_role(aman, BEHIND, 2, 2)
        self.assert_records(rahul, [b"Pizza"])

    def test_append_waiting_during_demotion(self):
        """A producer passes the first role check, then waits while its broker is demoted."""
        rahul = self.start_in("rahul", "follower")
        waiting, release = threading.Event(), threading.Event()

        def hold(index, body, forward):
            if armed.is_set():
                waiting.set()
                release.wait(1.5)
            return forward()
        armed = threading.Event()
        relay = Relay(rahul, hold)
        aman = self.start_in("aman", "leader", relay.port)
        self.assertEqual(request(aman, SYNC), synced(0))
        armed.set()
        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(request, aman, APPEND + b"first")
            self.assertTrue(waiting.wait(5))
            second = pool.submit(request, aman, APPEND + b"second")
            time.sleep(0.3)
            self.assertEqual(self.promote(rahul, aman), ok(2))
            release.set()
            self.assertEqual((first.result(), second.result()), (b"\x10", b"\x0b"))
        # The waiting append never used the new term to contact a peer.
        self.assertEqual(relay.connections, 1)
        for node in (aman, rahul):
            self.assert_records(node, [])

    def test_delayed_frames_from_old_term(self):
        aman, rahul = self.pair(b"Pizza")
        self.assertEqual(self.promote(rahul, aman), ok(2))
        self.assertEqual(request(rahul, SYNC), synced(1))
        for node in (rahul, aman):  # The new leader and its follower both refuse.
            self.assertEqual(request(node, copy([b"Pizza"], b"late")), stale(2))
            self.assertEqual(request(node, probe(b"Pizza")), stale(2))
            self.stop(self.processes[node])
        self.start_in("aman", "follower", port=aman)
        self.assertEqual(request(aman, copy([b"Pizza"], b"late")), stale(2))
        self.assert_records(aman, [b"Pizza"])

    def poll(self, port, group=b"g"):
        """Return the offset, receipt and payload of a delivery."""
        reply = request(port, b"\x04" + self.group(group))
        self.assertEqual(reply[0], 0, reply)
        return (*struct.unpack("!QQ", reply[1:17]), reply[17:])

    @staticmethod
    def group(name):
        return TOPIC + struct.pack("!H", len(name)) + name

    def commit(self, port, offset, receipt, group=b"g"):
        return request(port, b"\x05" + self.group(group) + struct.pack("!QQ", offset, receipt))

    def work(self, port, group=b"g"):
        offset, receipt, _ = self.poll(port, group)
        self.assertEqual(self.commit(port, offset, receipt, group), ok(offset + 1))
        return offset, receipt

    def test_groups_resume_on_new_leader(self):
        aman, rahul = self.pair(*self.ORDERS)
        self.work(aman)
        offset, receipt = self.work(aman)
        self.work(aman, b"billing")
        self.stop(self.processes[aman])
        self.stop(self.processes[rahul])  # Copied positions are on disk.
        self.start_in("rahul", "follower", port=rahul)
        self.assertEqual(self.promote(rahul, aman), ok(2))
        # A worker that lost its reply can repeat its last commit on the new leader.
        self.assertEqual(self.commit(rahul, offset, receipt), ok(2))
        self.assertEqual(self.poll(rahul)[::2], (2, b"a\0b"))
        self.assertEqual(self.poll(rahul, b"billing")[::2], (1, b""))
        self.assertEqual(self.poll(rahul, b"new")[::2], (0, b"Pizza"))

    def test_repeated_commit_after_handover(self):
        aman, rahul = self.pair(b"Pizza")
        offset, receipt = self.work(aman)
        self.assertEqual(self.promote(rahul, aman), ok(2))
        self.assertEqual(self.commit(rahul, offset, receipt), ok(1))
        self.assertEqual(self.commit(rahul, offset, receipt + 1), b"\x08")

    def test_commit_without_follower_is_repaired(self):
        aman, rahul = self.pair(*self.ORDERS)
        self.work(aman)
        self.stop(self.processes[rahul])
        self.work(aman)
        self.work(aman, b"billing")
        self.start_in("rahul", "follower", port=rahul)
        self.work(aman)  # The next commit skips over the missed position.
        self.assertEqual(request(aman, SYNC), synced(3))  # Sync copies the idle group.
        before = self.files("rahul")
        self.assertEqual(request(aman, SYNC), synced(3))
        self.assertEqual(self.files("rahul"), before)  # Known positions are not rewritten.
        self.stop(self.processes[aman])
        self.stop(self.processes[rahul])
        self.start_in("rahul", "follower", port=rahul)
        self.assertEqual(self.promote(rahul, aman), ok(2))
        self.assertEqual(request(rahul, b"\x06" + self.group(b"g")), ok(3))
        self.assertEqual(request(rahul, b"\x06" + self.group(b"billing")), ok(1))

    def test_group_never_moves_backward_or_past_history(self):
        aman, rahul = self.pair(b"Pizza", b"Tea")
        self.work(aman)
        self.work(aman)

        def send(records, term=1, group=b"g", receipt=struct.pack("!Q", 9)):
            header = struct.pack("!Q", term) + position(*records)
            return request(rahul, b"\x0d" + TOPIC + header + receipt + group)
        confirmed = b"\0" + position(b"Pizza", b"Tea")
        self.assertEqual(send([b"Pizza"]), confirmed)
        self.assertEqual(send([b"Coffee"], group=b"x"), b"\x0d")
        self.assertEqual(send([b"Pizza", b"Tea", b"Cake"], group=b"x"), b"\x0d")
        for bad in (send([b"Pizza"], group=b""), send([b"Pizza"], group=b"", receipt=b"1234567")):
            self.assertEqual(bad, b"\x05")
        self.assertEqual(self.promote(rahul, aman), ok(2))
        self.assertEqual(send([b"Pizza"], group=b"x"), stale(2))
        self.assertEqual(request(rahul, b"\x06" + self.group(b"g")), ok(2))
        self.assertEqual(request(rahul, b"\x06" + self.group(b"x")), ok(0))

    def test_old_leader_cannot_confirm_a_commit(self):
        aman, rahul = self.pair(b"Pizza")
        offset, receipt, _ = self.poll(aman)
        self.assertEqual(self.promote(rahul, aman), ok(2))
        self.assertEqual(self.commit(aman, offset, receipt), b"\x10")
        self.assertEqual(self.poll(rahul)[0], 0)  # Delivered again, never skipped.

    def test_many_groups_copy_in_bounded_steps(self):
        aman, rahul = self.pair(b"Pizza")
        self.stop(self.processes[rahul])
        names = [b"group %d" % i for i in range(8)]
        for name in names:
            self.work(aman, name)
        self.start_in("rahul", "follower", port=rahul)

        def slow(index, body, forward):
            if body[0] == 13:
                time.sleep(0.2)
            return forward()
        self.assertEqual(self.promote(aman, Relay(rahul, slow).port), ok(2))
        output = self.cli(aman, "sync")
        self.assertIn(b"copying group positions\n", output)
        self.assertTrue(output.endswith(b"synced, next offset: 1\n"))
        self.assertEqual(self.promote(rahul, aman), ok(3))
        for name in names:
            self.assertEqual(request(rahul, b"\x06" + self.group(name)), ok(1))

    def test_network_split_with_both_brokers_alive(self):
        """The leader runs on but cannot reach its follower, which gets promoted."""
        rahul = self.start_in("rahul", "follower")
        cut = threading.Event()
        relay = Relay(rahul, lambda index, body, forward: None if cut.is_set() else forward())
        aman = self.start_in("aman", "leader", relay.port)
        self.assertEqual(request(aman, APPEND + b"Pizza"), ok(0))
        cut.set()
        chef = self.start_in("chef", "follower")
        self.assertEqual(self.promote(rahul, chef), ok(2))
        self.assertEqual(request(rahul, SYNC), synced(1))
        self.assertEqual(request(rahul, APPEND + b"Tea"), ok(1))
        self.assertEqual(request(aman, APPEND + b"split"), b"\x0c")
        self.assert_records(aman, [b"Pizza"])
        cut.clear()
        self.assertEqual(request(aman, APPEND + b"split"), b"\x10")
        self.assert_records(rahul, [b"Pizza", b"Tea"])

    def test_two_promotions_from_the_same_term(self):
        aman, rahul = self.pair(b"Pizza")
        self.assertEqual(self.promote(aman, rahul), ok(2))
        self.assertEqual(self.promote(rahul, aman), ok(2))
        # Neither can confirm a record, so the tie stops writes instead of splitting them.
        for node in (aman, rahul):
            self.assertEqual(request(node, APPEND + b"tie"), b"\x0c")
            self.assert_records(node, [b"Pizza"])
        self.assertEqual(self.promote(rahul, aman), ok(3))
        self.assertEqual(request(rahul, APPEND + b"Tea"), ok(1))
        self.assert_role(aman, READY, 3, 2)

    def test_leader_moves_to_another_follower(self):
        aman, rahul = self.pair(b"Pizza")
        chef = self.start_in("chef", "follower")
        self.assertEqual(self.promote(aman, chef), ok(2))
        self.assertEqual(request(aman, APPEND + b"early"), b"\x0f")
        self.assertEqual(request(aman, SYNC), synced(1))
        self.assertEqual(request(aman, APPEND + b"Tea"), ok(1))
        self.assert_records(chef, [b"Pizza", b"Tea"])
        # The earlier follower still runs, but the leader no longer talks to it.
        self.assert_role(rahul, READY, 1, 1)

    def test_state_that_cannot_be_saved(self):
        aman, rahul = self.pair(b"Pizza")
        blocker = self.root / "rahul" / "replica.state.tmp"
        blocker.mkdir()  # Opening it as a file fails, even for root.
        self.assertEqual(self.promote(rahul, aman), b"\x06")
        self.assert_role(rahul, READY, 1, 1)
        self.assertEqual(request(aman, APPEND + b"Tea"), ok(1))
        # A broker that cannot save a newer term must not obey it either.
        self.assertEqual(request(rahul, probe(b"Pizza", b"Tea", term=7)), b"\x06")
        self.assert_role(rahul, READY, 1, 2)
        blocker.rmdir()
        self.assertEqual(self.promote(rahul, aman), ok(2))

    def test_startup_checks_saved_state(self):
        aman, rahul = self.pair(b"Pizza")
        for port in (aman, rahul):
            self.stop(self.processes[port])
        for name in ("aman", "rahul"):
            self.assertIn(b"replicated topic", self.refused_start(name))
        self.assertIn(b"different topic", self.refused_start("rahul", "--follower", "drinks"))
        path = self.root / "rahul" / "replica.state"
        saved = path.read_bytes()
        for bad in (b"", saved[:-1], saved[:5] + b"\1" + saved[6:], saved + b"x"):
            path.write_bytes(bad)
            self.assertIn(b"damaged", self.refused_start("rahul", "--follower", "orders"))
            self.assertEqual(path.read_bytes(), bad)
        path.write_bytes(saved)
        # A crash before the rename leaves a partial temporary file. It is ignored.
        (self.root / "rahul" / "replica.state.tmp").write_bytes(b"FM")
        self.start_in("rahul", "follower", port=rahul)
        self.assert_role(rahul, READY, 1, 1)
        self.assertEqual(self.promote(rahul, aman), ok(2))

    def test_invalid_requests_and_cli(self):
        aman, rahul = self.pair(b"Pizza")
        for port in (0, rahul):
            self.assertEqual(self.promote(rahul, port), b"\x05")
        for body in (PROMOTE, PROMOTE + b"\0", PROMOTE + b"\0\1x", ROLE + b"x",
                     b"\x4c" + TOPIC + b"\0\0"):
            self.assertEqual(request(rahul, body), b"\x05")
        self.assertEqual(request(rahul, b"\x0c\0\1x"), b"\x03")
        self.assert_role(rahul, READY, 1, 1)
        self.assertEqual(self.cli(aman, "role"), b"leader, term 1, next offset 1, follower port %d\n" % rahul)
        self.assertEqual(self.cli(rahul, "role"), b"follower, term 1, next offset 1, ready to promote\n")
        self.assertEqual(self.cli(rahul, "promote", str(aman)), b"promoted, leader in term 2\n")
        self.assertIn(b"newer leader", self.cli(aman, "sync", error=True))
        self.assertEqual(self.cli(aman, "role"), b"follower, term 2, next offset 1, not ready to promote\n")
        alone = subprocess.Popen([EXECUTABLE, "serve", "0"], stdout=subprocess.PIPE)
        self.addCleanup(self.stop, alone)
        port = int(alone.stdout.readline().split(b":")[1])
        self.assertEqual(request(port, ROLE), b"\x0b")
        self.assertIn(b"does not replicate", self.cli(port, "promote", "1", error=True))

    def test_no_order_is_confirmed_twice_during_handovers(self):
        """Producers keep using both brokers while leadership moves back and forth."""
        aman, rahul = self.pair()
        done = threading.Event()

        def produce(worker):
            confirmed, count = [], 0
            while not done.is_set():
                node = (aman, rahul)[(count + worker) % 2]
                payload = b"%d-%d" % (worker, count)
                count += 1
                reply = request(node, APPEND + payload)
                if reply[0] == 0:
                    confirmed.append((struct.unpack("!xQ", reply)[0], payload))
                else:
                    self.assertIn(reply, (b"\x0b", b"\x0c", b"\x0d", b"\x0e", b"\x0f", b"\x10"))
                time.sleep(0.01)
            return confirmed

        moves = 0
        with ThreadPoolExecutor(max_workers=3) as pool:
            producers = [pool.submit(produce, i) for i in range(3)]
            try:
                term, leader, other = 1, aman, rahul
                for _ in range(6):
                    time.sleep(0.4)
                    reply = self.promote(other, leader)
                    if reply[0] != 0:
                        self.assertEqual(reply, b"\x0f")
                        continue
                    term, leader, other = term + 1, other, leader
                    moves += 1
                    self.assertEqual(reply, ok(term))
                time.sleep(0.4)
            finally:
                done.set()
            confirmed = sorted(record for p in producers for record in p.result())
        self.assertGreater(moves, 0)
        self.assertGreater(len(confirmed), 0)
        offsets = [offset for offset, _ in confirmed]
        self.assertEqual(len(offsets), len(set(offsets)))
        for offset, payload in confirmed:
            self.assertEqual(read(leader, offset), b"\0" + payload)


if __name__ == "__main__":
    unittest.main()
