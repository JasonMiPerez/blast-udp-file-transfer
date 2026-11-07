# Transfer measurements

`scripts/benchmark.py` runs the real C++ sender and receiver on the same machine,
checks the finalized output with SHA-256, and records every attempted trial. It
uses Python's standard library and starts both programs automatically.

## Check one transfer first

```sh
make
python3 scripts/benchmark.py --sizes-mib 1 --records 256 --losses 0 --repeats 1
```

The command prints its new results directory. Nothing needs to be started in a
second terminal. Each run gets a fresh output directory, so it cannot reuse an
old received file and accidentally count that file as a successful transfer.

The default matrix uses 1 MiB, all three record sizes, loss probabilities of 0%,
10%, 20%, 30%, and 40% at both endpoints, and three attempts per setting:

```sh
python3 scripts/benchmark.py
```

This makes 45 trials and may take several minutes. It prints progress after each
trial. The seeds differ between endpoints and trials and are recorded with the
results. Seeds control the loss streams; operating-system scheduling can still
change the exact retransmission sequence and elapsed time.

## Planned file-size matrix

The team's plan calls for 10 MiB and 15 MiB files and five runs per setting. To
exercise that matrix locally:

```sh
python3 scripts/benchmark.py --sizes-mib 10,15 --repeats 5
```

That is 150 trials with the default record sizes and loss rates. Freeze the
settings before collecting a comparison. `--m` sets the blast size at both
endpoints; the default is 1,000. `--seed` changes the starting seed.

The default request timeout is 500 ms, the absolute blast limit is 60 seconds,
the absolute transfer limit is 300 seconds, and the receiver lingers for up to
20 seconds after completing its output. These correspond to the baseline
protocol profile. The runner rejects a linger shorter than 31 request attempts
plus a small margin. If you change the timeout, also choose a sufficient linger.
The runner uses fixed timeouts; adaptive timing is a separate experiment.

An independent process limit stops a stalled trial. Its default is the session
limit plus the linger and ten seconds of startup/cleanup allowance. Override it
with `--process-timeout SECONDS` when deliberately testing a different limit.
Ctrl+C stops the running programs and records the interrupted trial before
writing the summary. The result files remain available.

## Result files

| File | Contents |
| --- | --- |
| `configuration.json` | Parameters, operating system, Python version, Git commit, and whether the working tree had changes |
| `trials.csv` | One row for every attempted trial, including failures and interrupted attempts |
| `summary.csv` | Attempts, successes, failures, success rate, and both kinds of average throughput for each setting |
| `throughput.svg` | Throughput-versus-loss chart; open it in a browser or insert it into the report |
| `runs/` | Separate sender/receiver logs and their original CSV records for each trial |

`trials.csv` records each process's exit code, completion result, loss counters,
seeds, file verification, failure reason, and timing. It also retains whether the
receiver observed `DISCONNECT`. A receiver may finish through linger without
observing that message; this alone does not make a transfer fail.

A successful trial requires successful results from both programs and an exact
size/SHA-256 match for the finalized file. A correct receiver file does not turn
a failed sender into a successful trial: the sender must have received its final
completion response. Missing result rows also remain failed measurement trials.
The runner hashes only a finalized output, never an incomplete `.part` file.

Sender elapsed time runs from its first header attempt through its receipt of the
final successful report. It includes protocol setup, disk reads, packet transfer,
repairs, and the receiver's final write/close work. It excludes input generation,
post-run hashing, receiver linger, and sender teardown. Mbps means millions of
bits per second:

```text
successful goodput = file_bytes × 8 / sender_elapsed_seconds / 1,000,000
failed trial goodput = 0
```

`mean_all_mbps` averages across **every** attempted trial, assigning zero to
failures; this is the charted value. `mean_success_mbps` averages only successful
trials and is blank if none succeeded. Read either value alongside `success_rate`
and the attempt count. Failed trials are not silently discarded. The raw sender
measurement is retained separately as `sender_reported_mbps` in `trials.csv`.

The runner exits with status 1 if any trial failed, while still producing the
CSV files and chart. Status 130 identifies an interrupted run.

## Files and disk space

Inputs and received payloads normally use temporary directories under `data/`.
They are removed after verification; logs, CSV files, and graphs stay in the
results directory. Add `--keep-files` to retain all payloads and partial files
under the new results directory's `transfer-files/` folder. The full planned
matrix can then occupy several gigabytes.

Choose a new results directory with `--output PATH`; an existing directory is
rejected to prevent accidental mixing of runs. `--sender PATH` and
`--receiver PATH` select alternate builds, such as sanitizer builds, for checks.
Sanitizer runs are not suitable for reporting normal throughput.

## Local measurements versus the final experiment

These are **loopback measurements**: both processes run on one computer. They
check the full implementation and provide reproducible local comparisons, but
they do not measure a link between Jason's and Yusuf's computers. They also share
one machine's CPU and disk resources.

For the final assignment, build and validate both programs on Linux as required
by the handout. Repeat the agreed settings between the actual endpoint machines,
record both endpoints' CSV files and logs, and compare each finalized file.
Report the machines, network, compiler, file sizes, seeds, record/blast sizes,
timeouts, and failure accounting with the results. Do not present this script's
loopback chart as a two-machine network experiment.
