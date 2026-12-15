# Experiment results

The two experiments below use different file sizes, record sizes, timeout policies
and repetition counts. They are reported separately.

## 10 MiB two-Mac baseline

[home-sweep.csv](home-sweep.csv) contains 30 sender attempts: a 10 MiB file,
256-byte records, 1,000 records per blast, loss settings of 0%, 10%, 20%, 30% and
40%, and three seeds per setting for fixed and adaptive timeouts.

**29 of 30 attempts completed.** The fixed-timeout run at 40% loss with seed 2
reached the 300-second session deadline. Failed attempts remain in the CSV.
Averages restricted to successful transfers must say so. Sender completion
records are not independent file-hash verification.

[home-wifi.csv](home-wifi.csv) contains separate original home-link checks.

## 15 MiB WSL2-to-macOS extension

This later experiment used a 15 MiB file, adaptive timeouts, 1,000 records per
blast, 512- and 1,024-byte records, five simulated loss settings from 0% to 40%
at each endpoint, and two repetitions per configuration.

| Loss per direction | 512-byte records: mean Mbps | 1,024-byte records: mean Mbps |
| --- | ---: | ---: |
| 0% | 211.713 | 238.896 |
| 10% | 16.565 | 96.418 |
| 20% | 15.472 | 20.189 |
| 30% | 6.272 | 3.785 |
| 40% | 1.009 | 0.879 |

Means are calculated from the rounded report values, with decimal half-up rounding.

**All 20 transfers completed.** A December 15, 2026 offline audit matched the
sender, receiver and attempt records and freshly hashed the 20 retained received
files. Every file had the expected 15,728,640-byte size and SHA-256 matching the
source digest recorded during the experiment. A subsequent independent hash of
the retained WSL sender input also matched that digest. The sender logs identify
the input by name and size across all 20 attempts; the experiment manifest
records the same byte count and digest. The input and received files each had
SHA-256 `5414d777722a5ca9442e329e782110c262eea47c6861092cec69090266a52470`.
These are offline checks of retained files, not a rerun of the transfers.

The [rounded result table](wsl2-macos-15mib-summary.csv) was transcribed from
Appendix A of the November 2026 final report and checked against the recovered
sender timings. Its hash-match and exit-status fields are historical report
labels; the fresh retained-file audit is described separately above. The raw
logs and payloads are not included in this repository.

The two 1,024-byte-record runs at 30% loss took about 21.7 and 71.3 seconds.
Two repetitions per setting do not establish a precise performance estimate.

## Timing and integrity scope

Throughput is file bits divided by sender elapsed seconds, in decimal Mbps.
That interval includes setup, disk reads, transmission, repairs and receiver
finalization. It excludes later linger, cleanup and the external SHA-256 check.
The checksum comparison is an evaluation step, not a wire-protocol feature.
Completion does not establish power-loss durability.

See [experiment instructions](../docs/experiments.md) for the reproduction
settings and [testing plan](../docs/testing.md) for the original plan.

