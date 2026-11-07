#!/usr/bin/env python3
"""Transfer files between the real C++ sender and C++ receiver."""

import argparse
import csv
import hashlib
from pathlib import Path
import re
import selectors
import subprocess
import sys
import tempfile
import time
import unittest


ROOT = Path(__file__).resolve().parents[1]


def stop_process(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=2)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=2)
    if process.stdout:
        process.stdout.close()
    if process.stderr:
        process.stderr.close()


def receiver_port(process):
    """Wait for the actual bound port instead of guessing a free UDP port."""
    deadline = time.monotonic() + 3
    with selectors.DefaultSelector() as selector:
        selector.register(process.stdout, selectors.EVENT_READ)
        while time.monotonic() < deadline:
            if not selector.select(timeout=0.05):
                continue
            line = process.stdout.readline()
            match = re.search(r"receiver listening on (\d+)", line)
            if match:
                return int(match.group(1))
            if not line and process.poll() is not None:
                raise AssertionError("receiver exited before listening: " + process.stderr.read())
    raise AssertionError("receiver did not announce its bound port")


class SystemTests(unittest.TestCase):
    sender = ROOT / "bin" / "sender"
    receiver = ROOT / "bin" / "receiver"

    def transfer(self, *, rec=256, m=200, loss=0, size=None, receiver_m=None,
                 existing=False, sender_extra=(), receiver_extra=()):
        if size is None:
            size = rec * (3 * m + 13) + 17
        content = hashlib.shake_256(f"C++ BLAST {size}".encode()).digest(size)
        with tempfile.TemporaryDirectory(prefix="blast-system-") as folder:
            root = Path(folder)
            source = root / 'input, "quoted".bin'
            destination_dir = root / "received"
            destination_dir.mkdir()
            destination = destination_dir / source.name
            source.write_bytes(content)
            if existing:
                destination.write_bytes(b"keep this existing file")
            sender_csv, receiver_csv = root / "sender.csv", root / "receiver.csv"
            command = [str(self.receiver), "0", str(destination_dir), "--bind", "127.0.0.1",
                       "--m", str(receiver_m or m), "--loss", str(loss), "--seed", "53",
                       "--listen-timeout", "2000", "--blast-timeout", "8000",
                       "--session-timeout", "15000", "--linger", "1000",
                       "--csv", str(receiver_csv), "--quiet", *receiver_extra]
            receiver = subprocess.Popen(command, stdout=subprocess.PIPE,
                                        stderr=subprocess.PIPE, text=True, bufsize=1)
            try:
                port = receiver_port(receiver)
                command = [str(self.sender), "127.0.0.1", str(port), str(source),
                           "--rec", str(rec), "--m", str(m), "--loss", str(loss), "--seed", "17",
                           "--timeout", "20", "--blast-timeout", "8000",
                           "--session-timeout", "15000", "--csv", str(sender_csv),
                           "--quiet", *sender_extra]
                sender = subprocess.run(command, capture_output=True, text=True, timeout=20)
                stdout, stderr = receiver.communicate(timeout=4)
                diagnostic = sender.stdout + sender.stderr + stdout + stderr
                if existing:
                    self.assertNotEqual(sender.returncode, 0, diagnostic)
                    self.assertNotEqual(receiver.returncode, 0, diagnostic)
                    self.assertEqual(destination.read_bytes(), b"keep this existing file")
                else:
                    self.assertEqual(sender.returncode, 0, diagnostic)
                    self.assertEqual(receiver.returncode, 0, diagnostic)
                    self.assertTrue(destination.is_file(), diagnostic)
                    self.assertTrue(destination.read_bytes() == content, "received file differs")
                    self.assertEqual(list(destination_dir.glob("*.part")), [])
                with sender_csv.open(newline="") as stream:
                    sender_rows = list(csv.DictReader(stream))
                with receiver_csv.open(newline="") as stream:
                    receiver_rows = list(csv.DictReader(stream))
                self.assertEqual(len(sender_rows), 1)
                self.assertEqual(len(receiver_rows), 1)
                expected = "failed" if existing else "ok"
                self.assertEqual(sender_rows[0]["result"], expected)
                self.assertEqual(receiver_rows[0]["result"], expected)
                if not existing:
                    self.assertEqual(int(sender_rows[0]["m"]), receiver_m or m)
                    self.assertGreater(float(sender_rows[0]["throughput_mbps"]), 0)
                    self.assertIn(receiver_rows[0]["sender_confirmed"], ("0", "1"))
                return sender_rows[0], receiver_rows[0]
            finally:
                stop_process(receiver)

    def test_all_record_sizes_with_loss_both_ways(self):
        for rec in (256, 512, 1024):
            for loss in (0.0, 0.1, 0.2, 0.3, 0.4):
                with self.subTest(rec=rec, loss=loss):
                    self.transfer(rec=rec, loss=loss)

    def test_file_and_blast_boundaries(self):
        rec, m = 256, 200
        for size in (1, rec - 1, rec, rec + 1, m * rec - 1, m * rec, m * rec + 1):
            with self.subTest(size=size):
                self.transfer(rec=rec, m=m, size=size)

    def test_receiver_negotiates_smaller_blast(self):
        self.transfer(rec=512, m=1000, receiver_m=200, loss=0.2)

    def test_largest_blast_and_short_final_record(self):
        self.transfer(rec=1024, m=10000, size=10000 * 1024 + 17, loss=0.4)

    def test_existing_destination_is_preserved(self):
        self.transfer(existing=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--sender", type=Path, default=SystemTests.sender)
    parser.add_argument("--receiver", type=Path, default=SystemTests.receiver)
    options, test_args = parser.parse_known_args()
    SystemTests.sender = options.sender.resolve()
    SystemTests.receiver = options.receiver.resolve()
    for program in (SystemTests.sender, SystemTests.receiver):
        if not program.is_file():
            sys.exit(f"Program not found: {program}. Run make first.")
    unittest.main(argv=[sys.argv[0], *test_args], verbosity=2)
