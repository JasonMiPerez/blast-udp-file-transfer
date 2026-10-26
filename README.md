# BLAST UDP File Transfer

CSc412: Computer Networks · Prof. K. Ravindran · Fall 2026

**Team:** Yusuf Dirawi and Jason Perez

BLAST transfers files over UDP in groups of records called blasts. The receiver
reports missing records after each blast, and the sender retransmits those records
until the blast is complete.

## Status

Repository setup and planning only. The sender, receiver, garbler, tests, and build
configuration have not been implemented. There are no build or run commands yet.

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
