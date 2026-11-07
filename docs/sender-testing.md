# Sender testing checklist

## Start here

On the machine where you will test, check out `jason-sender-ready`, then run:

```sh
make
make check
```

This is the complete sender check: it starts its own test peers, transfers files,
compares exact contents, and checks failure cases. Nothing needs to be started
in a second terminal. Python 3 needs no additional packages.

For memory and integer-undefined-behavior checks:

```sh
make test-sanitize
```

A clean test result should show both C++ checks passing and the Python suite
ending in `OK`. The test timeouts are deliberately short; they are not the timing
settings for throughput measurements.

## Test with Jason's production receiver

This step starts after the C++ receiver is implemented. Start that receiver in
one terminal or on the other Linux machine, using the agreed 500 ms / 30-retry /
20-second-linger baseline. Then run the sender in another terminal:

```sh
./bin/sender RECEIVER_HOST 50000 data/input.bin --csv results/sender-runs.csv
```

Confirm the sender prints `DONE`, the receiver finishes its output, and the files
match. If both files are on the same machine:

```sh
cmp data/input.bin path/to/received/input.bin
```

`cmp` produces no output and exits successfully when the files are identical.
For separate machines, compare `sha256sum` results on Linux, or use
`shasum -a 256` on macOS.

Next repeat with 256-, 512-, and 1024-byte records and with loss on both endpoints.
Keep failed attempts in the results. The final performance experiment also needs
the agreed input sizes, repeated trials, graphs, and receiver-side validation;
the short sender test suite does not replace it.

## Validation performed for this branch

The sender was built with Apple Clang on macOS. Automated transfers checked exact
bytes for all three record sizes at 0%, 10%, 20%, 30%, and 40% loss in both
directions. Tests also cover multi-blast boundaries, small files, more than 150
missing ranges, setup/completion retries, incorrect responses, negotiation,
retry exhaustion, junk traffic, absolute deadlines, cancellation, CSV quoting,
and adaptive mode. C++ unit checks cover maximum record numbering and local
failure handling. The address/undefined-behavior sanitizer checks also passed.

The Linux build and transfers between the two production C++ programs still need
to be run on the machines used for the final experiments.
