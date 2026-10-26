# Testing plan

No tests or measurements have been produced yet. Final protocol tests will run
on Linux; macOS can be used during development.

## Correctness

1. Establish basic UDP communication, then test `FILE_HDR` and its acknowledgment.
2. Complete a transfer with no packet loss and compare the received file byte for
   byte with the original.
3. Exercise one-blast and multiple-blast transfers, partial final records, and
   packets containing more than one segment.
4. Test all supported record sizes: 256, 512, and 1,024 bytes. Check that DATA
   packets respect both the chosen record/segment caps and the full-packet MTU.
5. Drop DATA and control packets deliberately. Verify missing-record recovery,
   setup retries, repeated blast checks, and the receiver's final linger behavior.
6. Check that duplicate packets or acknowledgments do not corrupt the output.

## Throughput experiments

Follow the team's planned matrix:

- File sizes: 10 MiB and 15 MiB.
- Configured loss rates spanning 0% through 40%.
- Five runs per setting.
- Check every completed output file and record failed transfers.
- Graph average throughput against packet loss rate.

Choose and record the exact intermediate loss rates, blast sizes, timeout values,
and record-size combinations before collecting results. Keep conditions
consistent when comparing runs.

## What to record

For each run, record the file size, record size, blast size, configured loss rate,
actual dropped-packet count, elapsed transfer time, throughput, and completion and
file-integrity status. Record the garbler's random seed when supported so a run
can be reproduced.

Define the throughput measurement interval and units before testing. Keep failed
runs visible in the results and explain how they are treated when computing
averages. Do not silently exclude failures.

Keep large test inputs and received files under `data/` on each developer's
machine. Store the measurements, graphs, and descriptions needed for the report
under `results/`. The report must identify each student's contribution and include
the throughput-versus-loss graph required by the handout.
