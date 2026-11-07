# BLAST UDP File Transfer

CSc412 · Fall 2026 · Jason Perez (receiver) and Yusuf Dirwa (sender)

BLAST sends a file over UDP in groups of numbered records called blasts. After
sending a blast, the sender asks which records are missing, repairs those records,
and advances only when the receiver reports that the entire blast is complete.

## This branch

`jason-sender-ready` builds on Yusuf's `yusuf-sender` commit `499f861`. It finishes
the sender's deadline handling, cancellation, error reporting, and measurement
rules while preserving the shared packet format.

The C++ sender is runnable. Automated tests provide an independent Python UDP
peer that reconstructs the file and checks its contents. Jason's production C++
receiver and the final performance experiments remain separate work.

## Build and check

Use a C++17 compiler with `std::filesystem` support (GCC 9 or newer, or a current
Apple Clang/Clang installation), Make, and Python 3 for the integration tests.
There are no Python packages to install.

```sh
make
make check
```

`make check` runs the protocol/unit checks and then starts test peers automatically
on local UDP ports. It creates and removes its own temporary input/output files.
It checks all three record sizes, 0–40% loss in both directions, lost control
responses, repairs spanning more than 150 ranges, malformed responses, retry
limits, and absolute deadlines. A passing run ends with `OK`.

For individual suites:

```sh
make test               # C++ protocol and sender unit checks
make test-integration   # complete transfers against the Python test peer
make test-sanitize      # address/undefined-behavior checks, then transfers
```

The Python peer keeps records in memory; these checks verify the sender, not the
production receiver's disk buffering. The older `bin/test_receiver` is a
header-only stub and intentionally cannot complete a transfer.

## Send to the real receiver

Once the production receiver is listening, run:

```sh
./bin/sender RECEIVER_HOST 50000 data/input.bin --csv results/sender-runs.csv
```

Replace `RECEIVER_HOST` with its address and `data/input.bin` with your input.
Use `127.0.0.1` when both programs run on the same machine. The sender derives the
destination basename from the input path. Keep that input unchanged during a run.
Empty files are rejected by this protocol version.

```sh
./bin/sender --help
```

| Option | Default | Meaning |
| --- | --- | --- |
| `--rec 256\|512\|1024` | 256 | Bytes per record; the last record may be shorter |
| `--m 200..10000` | 1000 | Proposed records per blast; receiver may negotiate down |
| `--loss p` | 0 | Probability of dropping each outgoing datagram, `0 <= p < 1` |
| `--seed n` | 1 | Seed for the sender's loss generator |
| `--timeout ms` | 500 | Wait before retransmitting a control request |
| `--blast-timeout ms` | 60000 | Absolute limit covering disk wait, initial send, and repairs |
| `--session-timeout ms` | 300000 | Absolute limit from the first header attempt |
| `--adaptive` | off | Experimental adaptive control timeout |
| `--csv path` | none | Append one result row, including failed attempts |
| `--quiet` | off | Suppress progress messages; retain summary and warnings |

There are 30 retransmissions after each initial control request: 31 attempts
maximum. Progress and junk packets do not reset the absolute limits. Ctrl+C or
SIGTERM requests cleanup and records a failed attempt if final completion has
not already been confirmed. Exit status is 0 for confirmed transfer success,
1 for transfer/local failure, and 2 for invalid arguments.

## Completion and timing

The sender retains its active buffer until a matching empty `REC_MISS` confirms
that blast. A disk thread prefetches into one other buffer: two payload buffers
in total. Waiting for disk readiness, sending packets, and waiting for replies
all respect the active deadlines.

The receiver must finish writing and closing the final output before returning
its final empty report. The sender stops its transfer clock on receipt of that
report, then sends three best-effort `DISCONNECT` datagrams. Lost disconnects or
CSV warnings do not reverse confirmed file-transfer success.

Use fixed 500 ms timeouts and a 20-second receiver linger for the baseline lab
profile. If you change the timeout or enable adaptive mode, agree on a longer
receiver linger that covers the permitted final-query retry horizon plus margin.
Adaptive backoff can reach 8 seconds per request; a 20-second linger is not a
general guarantee for that configuration. Only unretransmitted setup exchanges
and the first query of a blast supply RTT samples; repair-query replies have no
query-generation identifier and are not sampled.

## Results

The summary and CSV distinguish packet attempts, datagrams accepted by the OS,
injected drops, and local send errors. A datagram counted as sent is not a claim
that it reached the receiver. Counts include control messages and disconnects.
An attempt interrupted before OS submission can remain in the attempt count
without appearing in the sent/drop/error totals.

`throughput_mbps` is file bytes × 8 divided by the time from the first header
attempt through the final successful report, then divided by 1,000,000. Failed
runs report zero throughput and retain their elapsed time and failure reason.
Receiver linger, post-run file comparison, and sender teardown are outside that
transfer interval.

Use a new CSV filename for this branch: its columns differ from the original
sender's output. An incompatible existing header is rejected with a warning,
and quoted filenames are escaped. CSV files should have one writer at a time.

## Receiver integration contract

Use `include/blast/protocol.h` at both endpoints. No wire fields were added.

- DATA packets carry at most 5, 2, or 1 records for record sizes 256, 512, or 1024.
- A missing report names the exact queried blast interval and lists up to 150
  sorted, disjoint missing ranges. Recompute the first remaining ranges after
  each repair; an empty list means that no records in the blast are missing.
- Identical repeated headers replay the original ACK without reopening output.
- An intermediate empty report grants permission to advance; reserve capacity
  for the next blast before sending it. Keep completed-interval metadata so a
  lost response can be replayed after advancing.
- The final empty report waits for all writes, close checks, and final rename.
- Type 6 is `DISCONNECT`. Ignore it before finalization; after finalization,
  accept it or keep replaying the final response until linger expires.

The older project-plan documents describe the project's scope. For the sender's
current packet format, retry limits, and commands, use this README and the shared
header. [Test details](tests/README.md) explain the automated peer and individual
checks. [Tomorrow's checklist](docs/sender-testing.md) separates sender validation
from the later two-program experiment.
