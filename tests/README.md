# Sender checks

Build the C++ programs, then run the integration suite:

```sh
make
python3 tests/sender_integration.py
```

Python 3 and its standard library are sufficient. The tests use temporary files
and randomly assigned loopback UDP ports; they do not contact another machine.

The suite checks:

- Exact file contents with 256-, 512-, and 1024-byte records, short final records,
  multiple blasts, and 0%, 10%, 20%, 30%, and 40% loss in both directions.
- A smaller negotiated blast size and more than 150 missing ranges.
- Lost setup, intermediate-completion, and final-completion responses.
- Wrong peers, transfer IDs, intervals, record sizes, and malformed responses.
- The 30-retransmission limit, junk traffic, and absolute blast/session deadlines.
- Invalid arguments, empty-file rejection, and CSV output, including quoted names.
- Ctrl+C/SIGTERM cancellation with a recorded failed attempt and zero throughput.

The timeout tests use short command-line limits to finish quickly. They are
correctness checks, not performance measurements.

To run one case or use a different sender executable:

```sh
python3 tests/sender_integration.py SenderTests.test_more_than_150_missing_ranges
python3 tests/sender_integration.py --sender /path/to/sender
```

The Python peer is a test fixture that stores received records in memory. It does
not replace Jason's production receiver or test its two-buffer disk-writing
implementation. After that receiver is implemented, repeat transfers between the
two C++ programs and compare the resulting files.
