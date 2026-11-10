#!/usr/bin/env python3
"""Exercise the sender against an independent, test-only UDP peer.

This peer keeps files in memory. It is not the project's disk-buffered receiver.
Run from the repository with: python3 tests/sender_integration.py
"""

import argparse
import collections
import csv
import hashlib
import heapq
from pathlib import Path
import random
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import unittest


ROOT = Path(__file__).resolve().parents[1]
HEADER, ACK, DATA, QUERY, MISSING, DISCONNECT = range(1, 7)


def missing_reply(xid, first, last, ranges=()):
    body = b"".join(struct.pack("!II", start, end) for start, end in ranges)
    return struct.pack("!BIIIH", MISSING, xid, first, last, len(ranges)) + body


class TestPeer:
    """Minimal wire peer with controlled loss and deliberately bad responses."""

    def __init__(self, *, loss=0.0, seed=991, silent=False, drop_ack=0,
                 drop_final=0, drop_intermediate=0, alternate_initial=False, inject_bad=False,
                 flood=None, always_missing=False, query_silence=False,
                 accepted_m=None):
        self.loss = loss
        self.rng = random.Random(seed)
        self.silent = silent
        self.drop_ack = drop_ack
        self.drop_final = drop_final
        self.drop_intermediate = drop_intermediate
        self.alternate_initial = alternate_initial
        self.inject_bad = inject_bad
        self.flood = flood
        self.always_missing = always_missing
        self.query_silence = query_silence
        self.accepted_m = accepted_m
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind(("127.0.0.1", 0))
        self.sock.settimeout(0.001)
        try:
            self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1 << 20)
        except OSError:
            pass
        self.other = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.other.bind(("127.0.0.1", 0))
        self.port = self.sock.getsockname()[1]
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.error = None
        self.sender = None
        self.header = None
        self.records = {}
        self.counts = collections.Counter()
        self.report_sizes = []
        self.pending = []
        self.sequence = 0
        self.first_query_seen = False
        self.complete = False
        self.current_first = 1
        self.valid_ack_sent = False
        self.bad_setup_sent = False
        self.bad_report_sent = False
        self.initial_record_dropped = False

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *unused):
        self.stop.set()
        self.thread.join(timeout=2)
        self.sock.close()
        self.other.close()

    def _reply(self, packet, delay=0.0):
        if self.rng.random() < self.loss:
            return
        if delay:
            self.sequence += 1
            heapq.heappush(self.pending, (time.monotonic() + delay,
                                         self.sequence, packet))
        else:
            self._submit(packet)

    def _submit(self, packet):
        if packet[0] == ACK:
            self.valid_ack_sent = True
        self.sock.sendto(packet, self.sender)

    def _run(self):
        try:
            while not self.stop.is_set():
                now = time.monotonic()
                while self.pending and self.pending[0][0] <= now:
                    _, _, packet = heapq.heappop(self.pending)
                    self._submit(packet)
                if self.sender and (self.flood == "setup" or
                                    self.flood == "report" and self.first_query_seen):
                    for _ in range(64):
                        self.sock.sendto(b"not a BLAST response", self.sender)
                try:
                    packet, address = self.sock.recvfrom(65535)
                except socket.timeout:
                    continue
                assert packet and len(packet) <= 1472, "oversized/empty sender datagram"
                if self.sender is None:
                    self.sender = address
                assert address == self.sender, "sender changed its UDP endpoint"
                kind = packet[0]
                self.counts[kind] += 1
                if self.silent or self.flood == "setup":
                    continue
                if kind == HEADER:
                    self._header(packet)
                elif kind == DATA:
                    self._data(packet)
                elif kind == QUERY:
                    self._query(packet)
                elif kind == DISCONNECT:
                    assert len(packet) == 5
                    assert struct.unpack("!BI", packet)[1] == self.xid
                    assert self.complete, "DISCONNECT arrived before full file completion"
                else:
                    raise AssertionError(f"unexpected sender message {kind}")
        except Exception as error:
            self.error = error
            self.stop.set()

    def _header(self, packet):
        assert len(packet) >= 19
        _, xid, size, rec, proposed_m, name_size = struct.unpack("!BIQHHH", packet[:19])
        assert len(packet) == 19 + name_size
        assert size > 0 and rec in (256, 512, 1024)
        assert 200 <= proposed_m <= 10000
        if self.header is not None:
            assert packet == self.header, "header changed on retry"
        else:
            self.header = packet
            self.xid, self.size, self.rec = xid, size, rec
            self.m = self.accepted_m or proposed_m
            assert 200 <= self.m <= proposed_m
            self.total = (size + rec - 1) // rec
        ack = struct.pack("!BIHH", ACK, xid, rec, self.m)
        if self.drop_ack:
            self.drop_ack -= 1
            return
        if self.inject_bad and not self.bad_setup_sent:
            self.bad_setup_sent = True
            for bad in (
                struct.pack("!BIHH", ACK, xid ^ 1, rec, self.m),
                struct.pack("!BIHH", ACK, xid, 300, self.m),
                struct.pack("!BIHH", ACK, xid, rec, 199),
                struct.pack("!BIHH", ACK, xid, rec, proposed_m + 1),
                ack + b"trailing bytes",
                ack + bytes(3000),
            ):
                self.sock.sendto(bad, self.sender)
            self.other.sendto(ack, self.sender)
            self._reply(ack, delay=0.045)
        else:
            self._reply(ack)

    def _data(self, packet):
        assert self.header is not None and self.valid_ack_sent, "DATA before valid ACK"
        assert len(packet) >= 7
        _, xid, segments = struct.unpack("!BIH", packet[:7])
        assert xid == self.xid and 1 <= segments <= 5
        assert len(packet) >= 7 + 8 * segments
        offset = 7 + 8 * segments
        previous = 0
        records_in_packet = 0
        decoded = []
        for index in range(segments):
            first, last = struct.unpack_from("!II", packet, 7 + 8 * index)
            assert 1 <= first <= last <= self.total and first > previous
            previous = last
            records_in_packet += last - first + 1
            for record in range(first, last + 1):
                count = min(self.rec, self.size - (record - 1) * self.rec)
                assert offset + count <= len(packet), "short DATA payload"
                decoded.append((record, packet[offset:offset + count]))
                offset += count
        assert records_in_packet <= {256: 5, 512: 2, 1024: 1}[self.rec]
        assert offset == len(packet), "extra DATA payload bytes"
        for record, data in decoded:
            assert record <= min(self.current_first + self.m - 1, self.total), \
                "sender advanced before a valid whole-blast completion"
            if self.alternate_initial and not self.first_query_seen and record % 2:
                continue
            if self.inject_bad and record == 1 and not self.initial_record_dropped:
                self.initial_record_dropped = True
                continue
            if record in self.records:
                assert self.records[record] == data, "repair changed a record's bytes"
            self.records[record] = data

    def _query(self, packet):
        assert len(packet) == 13 and self.header is not None
        _, xid, first, last = struct.unpack("!BIII", packet)
        assert xid == self.xid
        assert first >= 1 and (first - 1) % self.m == 0
        assert last == min(first + self.m - 1, self.total)
        assert first <= self.current_first, "query skipped an unfinished blast"
        self.first_query_seen = True
        if self.query_silence or self.flood == "report":
            return
        ranges = []
        for record in range(first, last + 1):
            if record not in self.records:
                if ranges and ranges[-1][1] + 1 == record:
                    ranges[-1] = (ranges[-1][0], record)
                else:
                    ranges.append((record, record))
        if self.always_missing:
            ranges = [(first, first)]
        self.report_sizes.append(len(ranges))
        if self.inject_bad and not self.bad_report_sent:
            self.bad_report_sent = True
            empty = missing_reply(xid, first, last)
            for bad in (
                missing_reply(xid ^ 1, first, last),
                missing_reply(xid, last + 1, last + self.m),
                missing_reply(xid, first, last, [(last + 1, last + 1)]),
                missing_reply(xid, first, last, [(2, 2), (1, 1)]),
                missing_reply(xid, first, last, [(first, first)] * 151),
                empty + b"extra",
                empty + bytes(3000),
            ):
                self.sock.sendto(bad, self.sender)
            self.other.sendto(empty, self.sender)
        if not ranges:
            self.current_first = max(self.current_first, last + 1)
            if last == self.total:
                assert len(self.records) == self.total
                self.complete = True
                if self.drop_final:
                    self.drop_final -= 1
                    return
            elif self.drop_intermediate:
                self.drop_intermediate -= 1
                return
        self._reply(missing_reply(xid, first, last, ranges[:150]))

    def contents(self):
        return b"".join(self.records[index] for index in range(1, self.total + 1))


class SenderTests(unittest.TestCase):
    sender = ROOT / "bin" / "sender"

    def run_transfer(self, *, rec=256, m=200, loss=0.0, size=None,
                     peer_options=None, extra=(), expect_success=True):
        if size is None:
            size = rec * (2 * m + 13) + 17
        content = hashlib.shake_256(f"BLAST fixture {size}".encode()).digest(size)
        with tempfile.TemporaryDirectory(prefix="blast-sender-test-") as folder:
            source = Path(folder) / 'input, "quoted".bin'
            results = Path(folder) / "results.csv"
            source.write_bytes(content)
            with TestPeer(**(peer_options or {})) as peer:
                command = [str(self.sender), "127.0.0.1", str(peer.port), str(source),
                           "--rec", str(rec), "--m", str(m), "--loss", str(loss),
                           "--seed", "17", "--timeout", "20", "--blast-timeout", "3000",
                           "--session-timeout", "5000", "--quiet", "--csv", str(results),
                           *extra]
                started = time.monotonic()
                result = subprocess.run(command, capture_output=True, text=True, timeout=8)
                elapsed = time.monotonic() - started
                time.sleep(0.02)
                self.assertIsNone(peer.error, f"test peer: {peer.error}; sender: {result.stdout}\n{result.stderr}")
                if expect_success:
                    self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                    self.assertTrue(peer.complete)
                    self.assertEqual(peer.contents(), content)
                else:
                    self.assertNotEqual(result.returncode, 0, result.stdout)
                    self.assertIn("FAILED", result.stdout + result.stderr)
                with results.open(newline="") as stream:
                    rows = list(csv.DictReader(stream))
                self.assertEqual(len(rows), 1)
                self.assertEqual(rows[0]["file"], source.name)
                self.assertEqual(rows[0]["result"], "ok" if expect_success else "failed")
                self.assertEqual(int(rows[0]["pkts_attempted"]),
                                 int(rows[0]["pkts_sent"]) + int(rows[0]["pkts_dropped"]))
                self.assertEqual(int(rows[0]["local_send_errors"]), 0)
                if not expect_success:
                    self.assertEqual(float(rows[0]["throughput_mbps"]), 0)
                return peer, result, elapsed, rows[0]

    def test_record_sizes_and_bidirectional_loss(self):
        for rec in (256, 512, 1024):
            for loss in (0.0, 0.1, 0.2, 0.3, 0.4):
                with self.subTest(rec=rec, loss=loss):
                    self.run_transfer(rec=rec, loss=loss, peer_options={"loss": loss})

    def test_single_short_record(self):
        for rec in (256, 512, 1024):
            with self.subTest(rec=rec):
                self.run_transfer(rec=rec, size=1)

    def test_adaptive_mode_with_loss(self):
        _, _, _, row = self.run_transfer(rec=512, loss=0.3, peer_options={"loss": 0.3},
                                         extra=("--adaptive",))
        self.assertEqual(int(row["adaptive"]), 1)

    def test_negotiated_smaller_blast(self):
        peer, _, _, row = self.run_transfer(m=1000, peer_options={"accepted_m": 200})
        self.assertEqual(peer.m, 200)
        self.assertEqual(int(row["m"]), 200)

    def test_more_than_150_missing_ranges(self):
        peer, _, _, _ = self.run_transfer(rec=1024, m=1000, size=1000 * 1024 - 7,
                                        peer_options={"alternate_initial": True})
        self.assertGreater(max(peer.report_sizes), 150)
        self.assertGreaterEqual(sum(size > 0 for size in peer.report_sizes), 4)

    def test_lost_setup_and_final_replies(self):
        peer, _, _, row = self.run_transfer(peer_options={"drop_ack": 2, "drop_final": 2,
                                                        "drop_intermediate": 1})
        self.assertGreaterEqual(peer.counts[HEADER], 3)
        self.assertGreaterEqual(int(row["timeouts"]), 5)
        self.assertEqual(peer.counts[DISCONNECT], 3)

    def test_invalid_responses_do_not_advance(self):
        self.run_transfer(peer_options={"inject_bad": True})

    def test_silent_peer_exhausts_exact_retry_budget(self):
        peer, _, elapsed, row = self.run_transfer(peer_options={"silent": True},
                                                extra=("--timeout", "5"), expect_success=False)
        self.assertEqual(peer.counts[HEADER], 31)
        self.assertEqual(int(row["timeouts"]), 31)
        self.assertLess(elapsed, 1.5)

    def test_junk_cannot_extend_request_deadlines(self):
        for phase in ("setup", "report"):
            with self.subTest(phase=phase):
                _, _, elapsed, row = self.run_transfer(peer_options={"flood": phase},
                                                      extra=("--timeout", "5"), expect_success=False)
                self.assertEqual(int(row["timeouts"]), 31)
                self.assertLess(elapsed, 1.5)

    def test_blast_deadline_bounds_continual_repairs(self):
        _, result, elapsed, _ = self.run_transfer(peer_options={"always_missing": True},
                                                 extra=("--blast-timeout", "120"), expect_success=False)
        self.assertIn("blast", result.stdout + result.stderr)
        self.assertGreater(elapsed, 0.07)
        self.assertLess(elapsed, 0.8)

    def test_session_deadline_clamps_long_request_wait(self):
        for options in ({"silent": True}, {"query_silence": True}):
            with self.subTest(options=options):
                _, result, elapsed, _ = self.run_transfer(peer_options=options,
                    extra=("--timeout", "1000", "--session-timeout", "120"), expect_success=False)
                self.assertIn("session", result.stdout + result.stderr)
                self.assertGreater(elapsed, 0.07)
                self.assertLess(elapsed, 0.8)

    def test_invalid_arguments(self):
        invalid = [("--m", "65736"), ("--m", "199"), ("--m", "10001"),
                   ("--m", "200x"), ("--rec", "300"), ("--loss", "nan"),
                   ("--loss", "1"), ("--seed", "4294967296"), ("--timeout", "0"),
                   ("--blast-timeout", "-1"), ("--session-timeout", "0")]
        with tempfile.TemporaryDirectory(prefix="blast-sender-args-") as folder:
            source = Path(folder) / "input.bin"
            source.write_bytes(b"x")
            for option, value in invalid:
                with self.subTest(option=option, value=value):
                    result = subprocess.run([str(self.sender), "127.0.0.1", "50000",
                                             str(source), option, value], capture_output=True, timeout=2)
                    self.assertEqual(result.returncode, 2)
            source.write_bytes(b"")
            result = subprocess.run([str(self.sender), "127.0.0.1", "50000", str(source)],
                                    capture_output=True, timeout=2)
            self.assertNotEqual(result.returncode, 0)

    def test_signals_record_cancelled_attempt(self):
        for sig in (signal.SIGINT, signal.SIGTERM):
            with self.subTest(signal=sig), tempfile.TemporaryDirectory(prefix="blast-cancel-") as folder:
                source = Path(folder) / "input.bin"
                results = Path(folder) / "results.csv"
                source.write_bytes(b"cancelled transfer")
                with TestPeer(silent=True) as peer:
                    command = [str(self.sender), "127.0.0.1", str(peer.port), str(source),
                               "--session-timeout", "3000", "--quiet", "--csv", str(results)]
                    with subprocess.Popen(command, stdout=subprocess.PIPE,
                                          stderr=subprocess.PIPE, text=True) as process:
                        deadline = time.monotonic() + 2
                        while not peer.counts[HEADER] and process.poll() is None and time.monotonic() < deadline:
                            time.sleep(0.005)
                        if not peer.counts[HEADER]:
                            process.kill()
                            self.fail("sender did not start its setup request")
                        process.send_signal(sig)
                        stdout, stderr = process.communicate(timeout=2)
                    self.assertEqual(process.returncode, 1, stdout + stderr)
                    self.assertIn("cancelled", stdout)
                    with results.open(newline="") as stream:
                        row = next(csv.DictReader(stream))
                    self.assertEqual(row["result"], "failed")
                    self.assertEqual(row["failure_reason"], "cancelled")
                    self.assertEqual(float(row["throughput_mbps"]), 0)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--sender", type=Path, default=SenderTests.sender)
    options, unittest_args = parser.parse_known_args()
    SenderTests.sender = options.sender.resolve()
    if not SenderTests.sender.is_file():
        sys.exit(f"Sender not found: {SenderTests.sender}. Run make first.")
    unittest.main(argv=[sys.argv[0], *unittest_args], verbosity=2)
