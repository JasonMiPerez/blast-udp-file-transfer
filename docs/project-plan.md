# Project plan

This is a planning document, not a record of completed implementation. It follows
the team's October 17, 2026 plan and the CSc412 BLAST assignment.

## Assignment requirements

- Implement BLAST on Linux using UDP sockets.
- Support a record size of 256, 512, or 1,024 bytes, fixed for each transfer.
- Transfer blasts of up to `M` records, with `M` in the range 200–10,000 and
  negotiable during setup.
- Put no more than 16 records in a packet. Packets may contain multiple segments;
  each segment is described by the first and last record numbers in its range.
- Allow disk reads, network transfers, and disk writes to proceed asynchronously.
- Recover from dropped packets, including dropped control packets.
- Measure throughput and packet loss, then submit source code and a report with
  a throughput-versus-loss graph and each teammate's contribution.

## Protocol outline

1. **Set up the transfer.** The sender sends `FILE_HDR` with the file size, record
   size, and destination filename. Receiving `FILE_HDR_ACK` confirms setup.
   Agree on the blast size during setup.
2. **Send a blast.** Send records in DATA packets with the segment range list in
   each packet's header. The number of records and segments can vary by packet.
3. **Check for missing records.** Send `IS_BLAST_OVER` with the blast's first and
   last record numbers. The receiver answers with `REC_MISS`, listing missing
   records. Resend the missing records and repeat until the list is empty.
4. **Finish.** After all writes, close checks, and final file publication, the
   receiver returns an empty missing-record list for the last blast. The sender
   accepts that confirmation and sends three best-effort DISCONNECT copies.
   The receiver also lingers so it can answer a repeated final query.

The implemented baseline uses 500 ms control timeouts, 30 retransmissions after
the initial request, a 60-second whole-blast limit, a 300-second transfer limit,
and 20 seconds of receiver linger. `include/blast/protocol.h` defines the compact
wire format, including at most 150 missing ranges per repair reply. See the
[architecture](architecture.md) and [README](../README.md) for current behavior.

## Team design choices

- Use C++17 and POSIX sockets; develop on macOS and validate on Linux.
- Use a disk thread and two buffers at each file-transfer endpoint.
- Default to 256-byte records.
- Limit DATA packets to five records and five segments. For 512- and 1,024-byte
  records, use fewer records per packet so the full IP packet, including all
  headers, fits the planned 1,500-byte MTU.
- Share the garbler, testing, and report work. Yusuf handles the sender; I handle
  the receiver.

The team's five-record cap is more conservative than the handout's maximum of
16. Packet capacity must account for protocol, UDP, and IP headers rather than
only record data.

## Original target schedule

| Target | Date |
| --- | --- |
| Handshake | October 25, 2026 |
| Complete file transfers | November 1, 2026 |
| Finish packet-loss tests | November 8, 2026 |
| Submit report | November 18, 2026 |

These are planned dates, not completion claims. Start implementation with basic
UDP communication between the sender and receiver, as directed by the handout.
