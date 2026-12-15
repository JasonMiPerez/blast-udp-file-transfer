# BLAST: Reliable File Transfer over UDP

**C++17 | Packet-loss recovery | Double-buffered disk I/O**

CSc412 | Fall 2026 | Jason Perez (receiver) and Yusuf Dirawi (sender)

This repository contains both C++ programs: a sender and a receiver that transfer
files over UDP, recover missing records, overlap network and disk work, and
record transfer results. It builds on Yusuf's sender and the team's combined
sender/receiver FSM.

## Measured results

| Experiment | Configuration | Completion and integrity evidence |
| --- | --- | --- |
| Two-Mac baseline | 10 MiB, 256-byte records, fixed/adaptive timeouts, 0-40% simulated loss | 29 of 30 sender attempts completed; one fixed-timeout attempt at 40% loss reached the session deadline. |
| WSL2-to-macOS extension | 15 MiB, 512/1,024-byte records, adaptive timeouts, 0-40% simulated loss | All 20 transfers completed. A later offline audit freshly hashed all 20 retained received files against the experiment's recorded source digest. |

These are separate experiments with different settings. The source sender file
was not rehashed during the later audit. See [results and measurement scope](results/README.md)
for settings, the rounded extension table, and limitations.

**My receiver contribution:** missing-record tracking, duplicate handling,
two-buffer ownership, background disk writes, and file finalization. Yusuf
implemented the sender; we shared the protocol and state-machine design.
The receiver overlaps incoming data with disk writes and confirms completion
after successful writes and close checks.

## Build

Use the `main` branch. Both Macs need a C++17 compiler and Make. Apple
Clang with the Command Line Tools works on macOS; GCC 9 or newer works on Linux.
Python 3 is only needed for the automated tests and experiment script.

From the repository folder on each computer:

```sh
make
```

This builds `bin/sender`, `bin/receiver`, and the C++ test programs. There are no
third-party libraries or Python packages to install.

## Send a file between two computers

Start with both computers on the same Wi-Fi or Ethernet network. Find the receiving
computer's local IPv4 address, for example `192.168.1.25`.

**On the receiving computer**, start the receiver:

```sh
./bin/receiver 50000 received --listen-timeout 300000
```

It creates `received` if needed and prints `receiver listening on 50000`. The
five-minute initial wait gives you time to start the sender. If macOS asks
whether the receiver may accept incoming connections, allow it.

**On the sending computer**, send a file:

```sh
./bin/sender RECEIVER_IP 50000 "/path/to/file"
```

Replace `RECEIVER_IP` with the receiver's address and `/path/to/file` with the actual input
path. Quotes allow spaces in the path. Do not use `127.0.0.1` for a different Mac;
that address refers to the computer running the command.

The completed file appears in the receiver's `received` folder under its original
basename. Both programs should report `DONE`. The receiver handles one transfer
and then exits; start it again for another file. It refuses to overwrite an
existing destination, so use a new output folder or move the previous result
before sending the same basename again.

For a manual integrity check, run this on the corresponding file on **each** computer
and compare the displayed SHA-256 values:

```sh
shasum -a 256 "/path/to/file"
```

A `setup timeout` usually means the receiver was not listening, the address or
port was wrong, or the network/firewall prevented UDP from reaching it. Check
those first. Some guest Wi-Fi networks prevent devices from contacting each
other. The programs use ordinary Terminal windows; no additional server service
needs to be installed.

## Check the complete system on one Mac

```sh
make check
```

This starts the test processes automatically and compares actual transferred
files. The checks cover all three record sizes, loss of 0-40% in both directions,
multiple blasts, short final records, more than 150 missing ranges, malformed
packets, duplicate messages, timeouts, cancellation, and existing-file protection.
The final suite runs the **real C++ sender and real C++ receiver together**.

```sh
make test               # C++ protocol, sender, and writer checks
make test-sender        # sender against an independent test peer
make test-receiver      # receiver against an independent test peer
make test-system        # actual C++ sender-to-receiver transfers
make test-sanitize      # address/undefined-behavior checks and transfer suites
```

The old `tests/test_receiver.cpp` remains a header-only development stub. It is
not built by `make` and is not the production receiver. Use `bin/receiver`.

## Loss and result recording

The garbler deliberately drops outgoing datagrams with the selected probability.
Apply loss at **both** endpoints for the team's experiment profile:

```sh
# Jason
./bin/receiver 50000 received-run2 --loss 0.2 --seed 2 --listen-timeout 300000 --csv results/receiver.csv

# Yusuf
./bin/sender RECEIVER_IP 50000 "/path/to/file" --loss 0.2 --seed 1 --csv results/sender.csv
```

Seeds control independent loss streams. Timing and operating-system scheduling
can still change the precise sequence of repairs between runs.

The experiment script can also launch both real programs locally and create
CSV results and an SVG throughput graph:

```sh
python3 scripts/benchmark.py --sizes-mib 1 --records 256 --losses 0 --repeats 1
```

See [experiment instructions](docs/experiments.md) for the full 10/15 MiB matrix,
five repetitions, loss rates, and failure accounting. Localhost results are
local measurements; collect the final two-machine/Linux measurements separately.

## Options

```sh
./bin/sender --help
./bin/receiver --help
```

| Setting | Sender | Receiver | Default |
| --- | --- | --- | --- |
| Record bytes | `--rec 256\|512\|1024` | Accepted from header | 256 |
| Records per blast | `--m 200..10000` proposes M | `--m 200..10000` caps M | 1000 |
| Outgoing drop probability | `--loss p` | `--loss p` | 0; must be below 1 |
| Loss-generator seed | `--seed n` | `--seed n` | Sender 1, receiver 2 |
| Control-request timeout | `--timeout ms` | - | 500 ms |
| Absolute blast limit | `--blast-timeout ms` | `--blast-timeout ms` | 60000 ms |
| Absolute transfer limit | `--session-timeout ms` | `--session-timeout ms` | 300000 ms |
| Initial setup wait | - | `--listen-timeout ms` | 30000 ms |
| Final-response replay | - | `--linger ms` | 20000 ms |
| Listening interface | - | `--bind IPv4` | 0.0.0.0, all local IPv4 interfaces |
| Results | `--csv path` | `--csv path` | Console summary only |
| Less progress output | `--quiet` | `--quiet` | Off |

The receiver can use port 0 to request an automatically assigned port; this is
used by the tests. For two-machine transfers, choose an explicit port such as
50000 and use the same port in the sender command.

There are 30 retransmissions after the initial header/query: 31 attempts maximum.
The fixed baseline uses 500 ms requests and 20 seconds of receiver linger.
Progress and unrelated packets never extend the absolute blast/session limits.
The sender's blast limit includes disk waits, initial DATA, and repairs. The
receiver's blast timer starts at the first valid DATA/query for that blast.

`--adaptive` is an optional sender experiment. It estimates request timeouts from
unretransmitted setup exchanges and each blast's first query, with backoff up to
8 seconds. Repair replies have no query-generation identifier and are not used
for RTT samples. If you change the timeout or enable adaptive mode, configure a
receiver linger that covers the allowed final-query retry horizon plus margin;
the baseline 20 seconds is not a general adaptive-mode guarantee.

## Completion and failures

The sender keeps the current blast available for repairs while a disk thread
prefetches the next one. The receiver has two payload buffers and one FIFO disk
writer. It acknowledges an intermediate blast only after reserving space for
the next one. It confirms the final blast only after all writes and close checks
succeed and the completed file is published.

Output is first written to an exclusive `.blast-...part` temporary file. The
receiver publishes it with an atomic hard-link operation and removes the temporary
name. This prevents overwriting even if another process creates the destination
while the transfer is running. Use a local filesystem that supports hard links,
as normal macOS and Linux filesystems do. An unsuccessful transfer retains its
identifiable partial file and reports its location; it is not presented as a
completed output. Completion here does not promise power-loss durability.

The sender stops its transfer clock when it receives the final empty report,
then sends three best-effort `DISCONNECT` messages. The receiver replays final
responses during linger if needed. If all disconnects are lost, it can exit with
`sender_confirmed=0` while the transfer itself has succeeded. The sender's result
and final file comparison determine whether the full transfer was confirmed.

Exit status 0 means sender-confirmed success or receiver-local file completion,
respectively. Status 1 means a transfer/local failure; status 2 means invalid
arguments. Ctrl+C/SIGTERM requests cleanup. Cancellation after the receiver has
already finalized the file does not delete that completed output.

CSV rows retain failed attempts, elapsed times, failure reasons, attempted/sent/
dropped packets, and local send errors. An OS-accepted datagram is not proof of
network delivery. Failed sender runs have zero throughput. Successful throughput
is `file_bytes * 8 / elapsed_seconds / 1,000,000` Mbps; the interval includes setup,
reads, transmission, repairs, and receiver finalization, and excludes later linger,
cleanup, and external file comparison. Use separate CSV files for the sender and
receiver and one writer per file; incompatible existing headers produce a warning.

## Project files

- `src/sender/sender.cpp`: sender, reader thread, retries, statistics.
- `src/receiver/receiver.cpp`: receiver FSM, validation, writer thread, finalization.
- `include/blast/protocol.h`: the shared packet encoding and decoding.
- `include/blast/net.h`: socket helpers and outbound garbler.
- `tests/`: independent fault tests and transfers between both C++ programs.
- `scripts/benchmark.py`: repeated measurements, file verification, CSV, graph.
- [Architecture and state machines](docs/architecture.md): implementation overview.
- [Test details](tests/README.md): individual suites and what they verify.

The retained experiments include a two-Mac baseline and a Linux/WSL2-to-macOS
extension. Fresh offline protocol and receiver-writer checks also passed during
the portfolio audit; the network experiments were not rerun in that audit.
Historical measurements, their limitations, and separate completion counts are
summarized in [results](results/README.md).

