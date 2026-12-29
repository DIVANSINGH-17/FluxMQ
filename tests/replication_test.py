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




if __name__ == "__main__":
    unittest.main()
