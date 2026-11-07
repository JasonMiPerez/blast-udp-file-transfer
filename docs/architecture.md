# BLAST implementation and state machines

The programs implement two communicating finite state machines. Each endpoint
has its own control state, timers, and disk thread. The wire format is shared;
there is no central service or connection broker.

A record is a numbered piece of the input. A blast is an interval of up to M
records. A DATA datagram carries one or more segments, where a segment describes
a consecutive range of record numbers followed by the corresponding bytes.
The last record can be shorter than the configured record size.

## Sender

```mermaid
stateDiagram-v2
    [*] --> PREPARE
    PREPARE --> WAIT_HEADER_ACK: send FILE_HDR
    WAIT_HEADER_ACK --> WAIT_HEADER_ACK: request timeout / retry
    WAIT_HEADER_ACK --> WAIT_BUFFER: valid negotiated ACK
    WAIT_BUFFER --> SEND_BATCH: expected buffer ready
    SEND_BATCH --> WAIT_REPORT: batch sent / query interval
    WAIT_REPORT --> WAIT_REPORT: request timeout / retry query
    WAIT_REPORT --> SEND_BATCH: nonempty missing ranges
    WAIT_REPORT --> WAIT_BUFFER: empty report / more blasts
    WAIT_REPORT --> DISCONNECT: final empty report / stop clock
    DISCONNECT --> DONE: best-effort disconnects and cleanup
    DONE --> [*]
    FAILED --> [*]
```

Active errors, cancellation, retry exhaustion, or blast/session expiry lead to
FAILED. Wrong peers, IDs, intervals, malformed packets, and stale acknowledgments
are discarded without extending timers. A matching empty report is the only
permission to advance. The active buffer remains available for retransmission
until that report arrives.

The reader publishes a persistent ready-buffer state; a notification is not a
one-time event that can be lost while the sender waits on the network. One slot
can be ready/filling while the other is in flight. Sender goodput timing ends at
final confirmation before thread cleanup and DISCONNECT.

## Receiver

```mermaid
stateDiagram-v2
    [*] --> PREPARE
    PREPARE --> LISTEN: bind UDP socket
    LISTEN --> RECEIVE: valid header / open temporary output and ACK
    RECEIVE --> RECEIVE: valid DATA / store new records
    RECEIVE --> RECEIVE: query with missing records / reply up to 150 ranges
    RECEIVE --> HANDOFF: full intermediate blast / queue once
    HANDOFF --> RECEIVE: reserve next buffer / reply empty for previous blast
    RECEIVE --> FINALIZE: full final blast / queue once
    FINALIZE --> LINGER: all writes closed / publish output and reply empty
    LINGER --> LINGER: repeated query / replay cached completion
    LINGER --> DONE: DISCONNECT or fixed linger expiry
    DONE --> [*]
    FAILED --> [*]
```

Before local file completion, fatal errors, cancellation, or the applicable
listen/blast/session deadline lead to FAILED. After publication, a teardown
failure preserves the completed output and is recorded as a warning.

HANDOFF and FINALIZE keep servicing packets while waiting for worker state.
Repeated queries never enqueue the same buffer twice. The receiver validates
the entire DATA datagram before copying any record, and a received-record flag
only changes from missing to present. Duplicate DATA cannot change stored bytes.

An identical repeated header replays the original ACK without reopening output.
The comparison uses the original proposed M, not just the accepted M. The
receiver also keeps a completed-record high-water mark, so an old exact blast
query gets its empty response even after the corresponding payload buffer has
been reused. Old DATA and future-blast DATA cannot alter the current interval.

## Buffer ownership and final output

```mermaid
flowchart LR
    subgraph Sender
        SF[FREE] --> SFI[FILLING] --> SR[READY] --> SI[IN_FLIGHT] --> SF
    end
    subgraph Receiver
        RF[FREE] --> RR[RECEIVING] --> RQ[QUEUED] --> RW[WRITING] --> RF
    end
```

There are exactly two payload buffers per endpoint. The sender network loop
owns the in-flight buffer. The receiver network loop exclusively owns the
RECEIVING slot; queued/writing bytes are immutable. The disk writer consumes a
FIFO queue so blasts reach the file in order. Mutex-protected ownership changes
are short; the file write itself occurs outside the mutex.

The receiver's exclusive `.part` file is closed and its byte count checked before
publication. Instead of an overwriting rename, `link()` atomically creates the
final name only if it is absent; `unlink()` then removes the temporary name.
This realizes the FSM's final-publication step while preventing a concurrent
process's file from being replaced. A final response cannot be sent before this
step succeeds. It guarantees application-level completion, not power-loss durability.

## Missing records and packet limits

`REC_MISS` contains the queried blast's complete interval and at most 150 missing
ranges within it. Each report is an independent repair batch, not a page from a
frozen snapshot. The receiver scans every flag, returns the first remaining
ranges, and recomputes after repairs. A full report is not evidence that later
records are present. An empty report requires every record in the blast and the
appropriate HANDOFF/FINALIZE condition.

The payload budget is 1,472 bytes, allowing for 20-byte IPv4 and 8-byte UDP
headers under a 1,500-byte IP MTU. Record sizes 256, 512, and 1,024 therefore use
at most 5, 2, and 1 records per DATA datagram. There are at most five segment
descriptors. A full 150-range report occupies 1,215 application bytes.

Fields are encoded explicitly in network byte order; C++ structs are not copied
onto the wire. `protocol.h` is the authoritative byte layout. Type 6 is
DISCONNECT; this version has no wire-level ERROR message or query-generation ID.
Files are nonempty and have at most UINT32_MAX records, numbered from 1.

## Timing and failure accounting

The fixed profile uses 500 ms control waits, 30 retransmissions after the initial
request, a 60-second whole-blast deadline, a 300-second transfer deadline, and a
20-second final linger. Receiver listen time defaults to 30 seconds. The sender
starts its blast deadline before waiting for the next disk buffer; the receiver
starts its deadline at the first valid current-blast DATA/query. Receiver
HANDOFF retires the old timer and leaves the next timer unarmed until traffic
for the next blast arrives. The session deadline still bounds an abandoned peer.

Absolute deadlines are checked independently of socket readability. Deliberately
dropped messages count as attempts and use ordinary recovery. Real local socket
or file errors are reported separately. Temporary would-block/interrupted sends
retry the same OS submission without drawing the garbler again. Disk waits are
cancellable; an external harness deadline additionally bounds a process stuck
inside an operating-system I/O call.

The receiver polls persistent disk-worker state at intervals of up to 10 ms when
there is no network event, while also checking deadlines. Benchmark results
include this implementation's coordination costs.

Sender DONE means final completion was acknowledged. Receiver DONE means its
file was completed; `sender_confirmed` records whether DISCONNECT was observed.
All disconnects can be lost without invalidating a sender that already received
its final report. Conversely, a correct file cannot rescue a trial whose sender
failed to obtain final confirmation. The experiment runner requires both
successful results and a finalized size/hash match and retains every failed
attempt in CSV and the failure-inclusive average.
