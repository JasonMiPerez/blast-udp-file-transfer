#!/usr/bin/env python3
"""Check the production receiver with an independent synthetic UDP sender."""

import argparse
import csv
import hashlib
from pathlib import Path
import re
import selectors
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import time
import unittest


ROOT = Path(__file__).resolve().parents[1]
HEADER, ACK, DATA, QUERY, MISSING, DISCONNECT = range(1, 7)


def header(xid, size, rec, m, name):
    name = name.encode() if isinstance(name, str) else name
    return struct.pack("!BIQHHH", HEADER, xid, size, rec, m, len(name)) + name


def data_packet(xid, ranges, payload):
    return (struct.pack("!BIH", DATA, xid, len(ranges)) +
            b"".join(struct.pack("!II", first, last) for first, last in ranges) + payload)


class ReceiverProcess:
    def __init__(self, executable, *, extra=(), prepare=None):
        self.temporary = tempfile.TemporaryDirectory(prefix="blast-receiver-test-")
        self.folder = Path(self.temporary.name)
        self.output = self.folder / "received"
        self.output.mkdir()
        self.csv = self.folder / "receiver.csv"
        if prepare:
            prepare(self.output)
        command = [str(executable), "0", str(self.output), "--bind", "127.0.0.1",
                   "--listen-timeout", "2000", "--blast-timeout", "1500",
                   "--session-timeout", "5000", "--linger", "350", "--quiet",
                   "--csv", str(self.csv), *extra]
        self.process = subprocess.Popen(command, stdout=subprocess.PIPE,
                                        stderr=subprocess.PIPE, text=True)
        self.startup = ""
        self.stdout = self.stderr = ""
        self.finished = False
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind(("127.0.0.1", 0))
        self.sock.settimeout(0.1)
        self.xid = 0x1234ABCD
        self.content = b""
        self.rec = 256
        self.m = 200
        self.total = 0
        self.name = "received.bin"
        with selectors.DefaultSelector() as ready:
            ready.register(self.process.stdout, selectors.EVENT_READ)
            deadline = time.monotonic() + 3
            while time.monotonic() < deadline:
                if not ready.select(0.05):
                    continue
                line = self.process.stdout.readline()
                self.startup += line
                match = re.search(r"receiver listening on (\d+)", line, re.I)
                if match:
                    self.address = ("127.0.0.1", int(match[1]))
                    break
                if not line:
                    raise AssertionError("receiver failed to start: " + self.process.stderr.read())
            else:
                self.process.kill()
                self.process.communicate()
                raise AssertionError("receiver did not print its listening port")

    def __enter__(self):
        return self

    def __exit__(self, *unused):
        if self.process.poll() is None:
            self.process.terminate()
        if not self.finished:
            try:
                self.process.communicate(timeout=2)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.communicate()
        self.sock.close()
        self.temporary.cleanup()

    def send(self, packet, sock=None):
        (sock or self.sock).sendto(packet, self.address)

    def receive(self, timeout=0.1):
        self.sock.settimeout(timeout)
        try:
            packet, address = self.sock.recvfrom(65535)
        except socket.timeout:
            return None
        assert address == self.address
        assert len(packet) <= 1472, "receiver sent an oversized datagram"
        return packet

    def begin(self, content, rec=256, proposed_m=200, name="received.bin"):
        self.content, self.rec, self.name = content, rec, name
        self.total = (len(content) + rec - 1) // rec
        self.original_header = header(self.xid, len(content), rec, proposed_m, name)
        self.send(self.original_header)
        packet = self.receive(1)
        assert packet is not None, "no setup ACK"
        assert len(packet) == 9
        kind, xid, accepted_rec, self.m = struct.unpack("!BIHH", packet)
        assert (kind, xid, accepted_rec) == (ACK, self.xid, rec)
        assert 200 <= self.m <= proposed_m
        return packet

    def bytes_for(self, record):
        return self.content[(record - 1) * self.rec:record * self.rec]

    def send_records(self, records):
        records = list(records)
        cap = {256: 5, 512: 2, 1024: 1}[self.rec]
        for offset in range(0, len(records), cap):
            chunk = records[offset:offset + cap]
            packet = data_packet(self.xid, [(record, record) for record in chunk],
                                 b"".join(self.bytes_for(record) for record in chunk))
            assert len(packet) <= 1472
            self.send(packet)
            if offset and offset % (64 * cap) == 0:
                time.sleep(0.001)

    def report(self, first, last, timeout=2):
        query = struct.pack("!BIII", QUERY, self.xid, first, last)
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            self.send(query)
            packet = self.receive(min(0.05, max(0.001, deadline - time.monotonic())))
            if packet is None:
                if self.process.poll() is not None:
                    break
                continue
            if packet[0] != MISSING:
                continue
            assert len(packet) >= 15
            kind, xid, start, end, count = struct.unpack("!BIIIH", packet[:15])
            assert (kind, xid) == (MISSING, self.xid)
            assert count <= 150 and len(packet) == 15 + 8 * count
            if (start, end) != (first, last):
                continue
            ranges = [struct.unpack("!II", packet[pos:pos + 8])
                      for pos in range(15, len(packet), 8)]
            previous = first - 1
            for low, high in ranges:
                assert first <= low <= high <= last and low > previous
                previous = high
            return ranges
        raise AssertionError(f"no report for [{first},{last}]")

    def complete_blast(self, first, last):
        self.send_records(range(first, last + 1))
        for _ in range(30):
            missing = self.report(first, last)
            if not missing:
                if last == self.total:
                    assert (self.output / self.name).read_bytes() == self.content
                return
            self.send_records(record for low, high in missing for record in range(low, high + 1))
        raise AssertionError("repair rounds did not complete")

    def transfer(self):
        for first in range(1, self.total + 1, self.m):
            self.complete_blast(first, min(first + self.m - 1, self.total))

    def finish(self, disconnect=True, timeout=3):
        if disconnect:
            self.send(struct.pack("!BI", DISCONNECT, self.xid))
        stdout, self.stderr = self.process.communicate(timeout=timeout)
        self.stdout = self.startup + stdout
        self.finished = True
        with self.csv.open(newline="") as stream:
            rows = list(csv.DictReader(stream))
        assert len(rows) == 1, f"expected one CSV result: {rows}"
        return rows[0]


class ReceiverTests(unittest.TestCase):
    receiver = ROOT / "bin" / "receiver"

    def peer(self, **options):
        return ReceiverProcess(self.receiver, **options)

    def assert_success(self, peer, confirmed=True):
        row = peer.finish(disconnect=confirmed)
        self.assertEqual(peer.process.returncode, 0, peer.stdout + peer.stderr)
        self.assertEqual(row["result"], "ok")
        self.assertEqual(int(row["sender_confirmed"]), int(confirmed))
        self.assertEqual((peer.output / peer.name).read_bytes(), peer.content)
        return row

    def test_short_final_records_and_all_record_sizes(self):
        for rec in (256, 512, 1024):
            for size in (1, 2 * rec + 7):
                with self.subTest(rec=rec, size=size), self.peer() as peer:
                    peer.begin(hashlib.shake_256(str(size).encode()).digest(size), rec=rec)
                    peer.transfer()
                    self.assert_success(peer)

    def test_duplicate_and_conflicting_headers_preserve_received_data(self):
        with self.peer(extra=("--m", "200")) as peer:
            ack = peer.begin(b"A" * 256 + b"B" * 256, proposed_m=1000)
            self.assertEqual(peer.m, 200)
            peer.send_records([1])
            peer.send(peer.original_header)
            self.assertEqual(peer.receive(1), ack)
            # Accepted M is 200, but a retry must still propose the original 1000.
            peer.send(header(peer.xid, len(peer.content), 256, 200, peer.name))
            self.assertIsNone(peer.receive(0.05))
            peer.send(header(peer.xid, len(peer.content), 256, 1000, "changed.bin"))
            self.assertIsNone(peer.receive(0.05))
            self.assertEqual(peer.report(1, 2), [(2, 2)])
            peer.transfer()
            self.assert_success(peer)
            self.assertFalse((peer.output / "changed.bin").exists())

    def test_malformed_datagram_does_not_partially_change_flags(self):
        with self.peer() as peer:
            peer.begin(hashlib.shake_256(b"validation").digest(7 * 256))
            malformed = [
                data_packet(peer.xid, [(1, 1), (2, 2)], b"A" * 511),
                data_packet(peer.xid, [(1, 1), (8, 8)], b"A" * 512),
                data_packet(peer.xid, [(2, 2), (1, 1)], b"A" * 512),
                data_packet(peer.xid, [(1, 2), (2, 2)], b"A" * 768),
                data_packet(peer.xid, [(0, 0)], b"A" * 256),
                data_packet(peer.xid ^ 1, [(1, 1)], b"A" * 256),
                data_packet(peer.xid, [(1, 6)], b"A" * 1536),
                data_packet(peer.xid, [(1, 1)], b"A" * 257),
                data_packet(peer.xid, [(1, 1)], b"A" * 256) + bytes(3000),
                struct.pack("!BIH", DATA, peer.xid, 2) + bytes(8),
            ]
            for packet in malformed:
                peer.send(packet)
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as other:
                other.bind(("127.0.0.1", 0))
                peer.send(data_packet(peer.xid, [(1, 1)], peer.bytes_for(1)), other)
            self.assertEqual(peer.report(1, 7), [(1, 7)])
            peer.send_records([1])
            peer.send(data_packet(peer.xid, [(1, 1)], b"Z" * 256))
            self.assertEqual(peer.report(1, 7), [(2, 7)])
            peer.transfer()
            self.assert_success(peer)

    def test_missing_ranges_are_recomputed_in_batches_of_150(self):
        with self.peer(extra=("--m", "1000")) as peer:
            peer.begin(hashlib.shake_256(b"500 ranges").digest(1000 * 1024),
                       rec=1024, proposed_m=1000)
            peer.send_records(range(2, 1001, 2))
            peer.send_records(range(2, 1001, 2))
            first_report = peer.report(1, 1000)
            self.assertEqual(first_report, [(n, n) for n in range(1, 300, 2)])
            sizes = []
            missing = first_report
            while missing:
                sizes.append(len(missing))
                peer.send_records(record for low, high in missing for record in range(low, high + 1))
                missing = peer.report(1, 1000)
                self.assertLess(len(sizes), 10)
            self.assertEqual(sizes, [150, 150, 150, 50])
            self.assert_success(peer)

    def test_record_size_specific_packet_caps(self):
        for rec, cap in ((512, 2), (1024, 1)):
            with self.subTest(rec=rec), self.peer() as peer:
                peer.begin(b"A" * (rec * cap + 1), rec=rec)
                # The short last record makes this fit the MTU, but the agreed
                # record-count cap still requires the receiver to reject it.
                packet = data_packet(peer.xid, [(1, peer.total)], peer.content)
                self.assertLess(len(packet), 1472)
                peer.send(packet)
                self.assertEqual(peer.report(1, peer.total), [(1, peer.total)])
                peer.transfer()
                self.assert_success(peer)

    def test_old_queries_and_data_after_buffer_reuse(self):
        with self.peer() as peer:
            peer.begin(hashlib.shake_256(b"three blasts").digest(400 * 256 + 17))
            peer.send_records([201])  # Future blast has no reserved permission yet.
            peer.send(struct.pack("!BI", DISCONNECT, peer.xid))
            peer.complete_blast(1, 200)
            peer.send(data_packet(peer.xid, [(1, 1)], b"Z" * 256))
            peer.send_records([401])
            self.assertEqual(peer.report(201, 400), [(201, 400)])
            self.assertEqual(peer.report(1, 200), [])
            peer.send(struct.pack("!BIII", QUERY, peer.xid, 1, 199))
            self.assertIsNone(peer.receive(0.05))
            peer.complete_blast(201, 400)
            self.assertEqual(peer.report(1, 200), [])
            self.assertEqual(peer.report(201, 400), [])
            peer.complete_blast(401, 401)
            self.assert_success(peer)

    def test_final_reply_replays_without_extending_linger(self):
        with self.peer(extra=("--linger", "300")) as peer:
            peer.begin(b"finished output")
            peer.transfer()
            started = time.monotonic()
            replies = 0
            while peer.process.poll() is None and time.monotonic() - started < 1.5:
                peer.send(struct.pack("!BIII", QUERY, peer.xid, 1, 1))
                packet = peer.receive(0.04)
                if packet:
                    self.assertEqual(packet, struct.pack("!BIIIH", MISSING, peer.xid, 1, 1, 0))
                    replies += 1
                time.sleep(0.01)
            elapsed = time.monotonic() - started
            self.assertGreaterEqual(replies, 2)
            self.assertGreater(elapsed, 0.15)
            self.assertLess(elapsed, 1.0, "duplicate queries extended linger")
            self.assert_success(peer, confirmed=False)

    def test_deadlines_are_not_extended_by_traffic(self):
        for phase in ("listen", "session", "blast"):
            with self.subTest(phase=phase), self.peer(extra=(f"--{phase}-timeout", "150")) as peer:
                if phase != "listen":
                    peer.begin(b"a" * 512)
                if phase == "blast":
                    self.assertEqual(peer.report(1, 2), [(1, 2)])
                started = time.monotonic()
                while peer.process.poll() is None and time.monotonic() - started < 1:
                    if phase == "session":
                        peer.send(peer.original_header)
                    elif phase == "blast":
                        peer.send_records([1])
                    else:
                        peer.send(b"junk")
                    time.sleep(0.003)
                elapsed = time.monotonic() - started
                row = peer.finish(disconnect=False)
                self.assertNotEqual(peer.process.returncode, 0)
                self.assertEqual(row["result"], "failed")
                self.assertIn(phase, row["failure_reason"].lower())
                self.assertLess(elapsed, 0.8)
                self.assertFalse((peer.output / peer.name).exists())

    def test_cancellation_never_publishes_incomplete_file(self):
        for sig in (signal.SIGINT, signal.SIGTERM):
            with self.subTest(signal=sig), self.peer() as peer:
                peer.begin(b"a" * 512)
                peer.send_records([1])
                peer.process.send_signal(sig)
                row = peer.finish(disconnect=False)
                self.assertEqual(peer.process.returncode, 1)
                self.assertEqual(row["result"], "failed")
                self.assertIn("cancel", row["failure_reason"].lower())
                self.assertFalse((peer.output / peer.name).exists())

    def test_invalid_headers_are_ignored(self):
        with self.peer() as peer:
            for name in (b"../escape.bin", b"a/b", b"a\\b", b".", b"..", b"a\x00b", b""):
                peer.send(header(peer.xid, 1, 256, 200, name))
                self.assertIsNone(peer.receive(0.02))
            for size, rec, m in ((0, 256, 200), (1, 0, 200), (1, 300, 200),
                                 (1, 256, 199), (1, 256, 10001), ((1 << 64) - 1, 256, 200)):
                peer.send(header(peer.xid, size, rec, m, "bad.bin"))
                self.assertIsNone(peer.receive(0.02))
            peer.begin(b"valid")
            peer.transfer()
            self.assert_success(peer)
            self.assertFalse((peer.folder / "escape.bin").exists())
            self.assertFalse((peer.output / "bad.bin").exists())

    def test_existing_destination_is_preserved(self):
        with self.peer(prepare=lambda folder: (folder / "existing.bin").write_bytes(b"keep me")) as peer:
            peer.send(header(peer.xid, 1, 256, 200, "existing.bin"))
            row = peer.finish(disconnect=False)
            self.assertNotEqual(peer.process.returncode, 0)
            self.assertEqual(row["result"], "failed")
            self.assertEqual((peer.output / "existing.bin").read_bytes(), b"keep me")

    def test_destination_created_during_transfer_is_not_overwritten(self):
        with self.peer() as peer:
            peer.begin(b"incoming bytes", name="raced.bin")
            peer.send_records([1])
            (peer.output / peer.name).write_bytes(b"another writer")
            peer.send(struct.pack("!BIII", QUERY, peer.xid, 1, 1))
            row = peer.finish(disconnect=False)
            self.assertNotEqual(peer.process.returncode, 0)
            self.assertEqual(row["result"], "failed")
            self.assertEqual((peer.output / peer.name).read_bytes(), b"another writer")
            self.assertIsNone(peer.receive(0.05), "receiver sent success despite publication failure")

    def test_invalid_arguments(self):
        invalid = [("--m", "199"), ("--m", "65736"), ("--loss", "nan"),
                   ("--loss", "1"), ("--seed", "4294967296"),
                   ("--linger", "-1"), ("--session-timeout", "0"),
                   ("--blast-timeout", "0"), ("--listen-timeout", "0")]
        with tempfile.TemporaryDirectory(prefix="blast-receiver-args-") as folder:
            for option, value in invalid:
                with self.subTest(option=option, value=value):
                    process = subprocess.run([str(self.receiver), "0", folder, option, value],
                                             capture_output=True, timeout=2)
                    self.assertEqual(process.returncode, 2)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--receiver", type=Path, default=ReceiverTests.receiver)
    options, unittest_args = parser.parse_known_args()
    ReceiverTests.receiver = options.receiver.resolve()
    if not ReceiverTests.receiver.is_file():
        sys.exit(f"Receiver not found: {ReceiverTests.receiver}. Run make first.")
    unittest.main(argv=[sys.argv[0], *unittest_args], verbosity=2)
