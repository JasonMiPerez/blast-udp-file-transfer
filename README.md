# BLAST UDP File Transfer

CSc412: Computer Networks · Prof. K. Ravindran · Fall 2026

**Team:** Yusuf Dirawi and Jason Perez

BLAST transfers files over UDP in groups of records called blasts. The receiver
reports missing records after each blast, and the sender retransmits those records
until the blast is complete.

## Status

| Part | State |
| --- | --- |
| Shared protocol (`include/blast/protocol.h`, `net.h`) | Done: all message formats, garbler, record helpers |
| Sender (`src/sender/sender.cpp`) | Done: setup, blasts, REC_MISS repair, DISCONNECT, disk-reader thread, stats |
| Receiver (`src/receiver/`) | Not started (Jason) |
| Experiment scripts and graph | Not started |

`tests/test_receiver.cpp` is only a stub that answers `FILE_HDR`; it does not
answer `IS_BLAST_OVER`, so with it the sender completes setup and then times out.

## Build and run the sender

```sh
make            # builds bin/sender, bin/test_receiver, bin/protocol_test
make test       # protocol encode/decode checks

./bin/sender <host> <port> <file> [--rec 256|512|1024] [--m 200..10000]
             [--loss p] [--seed s] [--timeout ms] [--adaptive] [--csv path] [--quiet]
```

- `--loss p` drops each outgoing packet with probability `p` (the garbler);
  `--seed` makes a run repeatable.
- `--adaptive` sets the `IS_BLAST_OVER` timeout from measured round-trip times
  (smoothed RTT + 4 x deviation, Karn's rule, capped backoff) instead of a fixed
  `--timeout` (default 500 ms).
- `--csv` appends one line per run (time, throughput in Mbps, packets sent,
  dropped, retransmitted, timeouts) for the throughput-vs-loss graph.
- Throughput = file size x 8 / time from the first `FILE_HDR` to the final empty
  `REC_MISS`.

### Notes for the receiver (protocol changes on Nov 7)

- New message `DISCONNECT` (type 6, 5 bytes: type + xid). The sender sends three
  copies after the last blast; the receiver should still linger in case all
  are lost.
- Record size is per transfer (256, 512 or 1024, from `FILE_HDR`): use
  `num_records(size, rec)`, `record_offset(k, rec)`, `record_len(k, size, rec)`.
  DATA packets carry `recs_per_pkt(rec)` records at most (5, 2 or 1).
- `M_MAX` is now 10,000 (handout range). The receiver may answer `FILE_HDR_ACK`
  with a smaller M; the sender uses whatever M the ACK carries.
- `REC_MISS` may list at most 150 ranges; list the first 150 and the sender
  will ask again for the rest.

## Planned implementation

- C++17 with POSIX UDP sockets.
- Development on macOS; final testing on Linux, as required by the assignment.
- A sender, a receiver, and a garbler that drops packets at a controlled rate.
- Disk threads and two buffers at the sender and receiver to overlap disk and
  network activity.
- A default record size of 256 bytes, with 512- and 1,024-byte records also tested.
- Up to five records and five segments per DATA packet in the team's design,
  using fewer records when needed to fit the full IP packet within a 1,500-byte
  MTU. These are team choices within the assignment's limits.

See [the project plan](docs/project-plan.md) for protocol requirements and
[the testing plan](docs/testing.md) for correctness and throughput checks.

## Repository layout

```text
src/
  sender/       Sender implementation
  receiver/     Receiver implementation
  garbler/      Controlled packet loss
  common/       Shared protocol utilities
include/blast/  Shared C++ headers
tests/          Test code and supporting scripts
docs/           Project and testing plans
data/           Local transfer inputs and outputs
results/        Recorded measurements and graphs
```

## Responsibilities

| Work | Owner |
| --- | --- |
| Sender | Yusuf Dirawi |
| Receiver | Jason Perez |
| Garbler, testing, and report | Both |

Keep the repository private and limit access to the team and authorized course
staff. The assignment prohibits sharing code or experimental results between
teams.

These documents summarize the team's October 17 project plan and the course
handout. The original handout is the authority for assignment requirements;
unresolved details should be checked with the professor.
