# Sender and full-system testing

The branch now includes the production receiver. Use the [main README](../README.md)
for two-Mac commands and the [test guide](../tests/README.md) for individual checks.

```sh
make
make check
```

`make check` runs both endpoint fault suites and actual C++ sender-to-receiver
transfers. `make test-system` selects only the latter. The programs and automated
checks have been run on macOS; repeat the deployment check on your actual network
and the final validation on Linux for the assignment.

For the planned file-size/loss matrix, preserved failures, CSV output, and the
throughput graph, see [experiments](experiments.md).
