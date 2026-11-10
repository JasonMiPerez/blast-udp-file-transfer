# Protocol checks

Build and run every suite:

```sh
make
make check
```

Only Python 3's standard library is used. Tests create temporary files, bind
randomly assigned loopback UDP ports, and start their own processes. No other
machine or manually started receiver is needed.

| Command | What it checks |
| --- | --- |
| `make test` | Wire encoding/decoding, record-number boundaries, sender waits/errors, disk-writer ownership and errors |
| `make test-sender` | Sender against an independent Python peer, including controlled bad responses and loss |
| `make test-receiver` | Receiver against a synthetic sender, including malformed DATA, duplicate headers, replay, deadlines, and filename races |
| `make test-system` | Real C++ sender and receiver transferring files and checking exact contents |
| `make test-sanitize` | AddressSanitizer/UndefinedBehaviorSanitizer builds, unit checks, and all integration suites |

The sender and system suites exercise 256-, 512-, and 1024-byte records at 0%,
10%, 20%, 30%, and 40% loss in both directions. Tests also cover short final
records, multiple blasts, negotiated blast sizes, more than 150 missing ranges,
lost control responses, incorrect peers/IDs/intervals, exhausted retries, junk
traffic, absolute deadlines, cancellation, quoted CSV names, and preservation of
existing output. The full-system suite also checks a 10,000-record blast and
byte boundaries around records and blasts.

The independent Python peers intentionally omit production disk buffering.
They test one endpoint's contract in isolation. `system_integration.py` uses both
production C++ programs, including the real disk reader and writer.

## Run a particular test or alternate build

```sh
python3 tests/sender_integration.py SenderTests.test_more_than_150_missing_ranges
python3 tests/receiver_integration.py ReceiverTests.test_old_queries_and_data_after_buffer_reuse
python3 tests/system_integration.py SystemTests.test_file_and_blast_boundaries
python3 tests/system_integration.py --sender bin/sender_sanitized --receiver bin/receiver_sanitized
```

The timeout tests deliberately use short limits so they finish quickly. They
are correctness checks, not throughput measurements. For measurements, use the
[experiment runner](../docs/experiments.md) with a documented, fixed profile.

The two-machine deployment check is still needed on the actual network. Run the
same builds on both Macs, transfer a file, and compare its SHA-256 values. Final
Linux runs and the planned measurements are required for the course report.
