# TynBase

TynBase gives an automated change to a PostgreSQL database its own disposable copy, then checks what it really did. The check covers the final rows and every row that a committed transaction touched, also when the change was undone before the end. The planned answer is PASS, FAIL or UNKNOWN. A gap in the evidence always gives UNKNOWN.

**Status: early development, not ready for use.** The log capture and the reducer report the right rows in every known case that they can decide so far, on PostgreSQL 18.7 and ZFS. The tool does not give PASS or FAIL yet. All speed limits are still open. See the [results](docs/results.md).

| Look for | Page |
|---|---|
| Test results and what is still open | [docs/results.md](docs/results.md) |
| Everything else | [docs/README.md](docs/README.md) |

## What works today

| Part | State |
|---|---|
| Seed database on ZFS with a signed manifest | Tested |
| One disposable branch for each trial | Tested |
| Capture of a trial's changes from the PostgreSQL log | Tested on the known cases |
| Reduction to the touched rows and their final changes | Tested on the known cases and random histories |
| PASS, FAIL or UNKNOWN from a rule | Not in the tool yet. In the tests, test code applies the rule |
| Speed and cost | Not proven |
| Many trials at once | Not tested |
| A service, an installer | Not built |

## Example

A change may touch order 7 only. In one transaction it sets order 7 to 1, sets order 8 to 1, then sets order 8 back to 0. The final rows look right. The answer must be FAIL, because order 8 was written.

## Tools

All versions and checksums are in [versions.toml](versions.toml): PostgreSQL 18.7, Rust 1.100.1 and Python 3.13.18 on Ubuntu 24.04. Pure logic also builds on macOS. Database tests need Linux.

## Tests

[docs/testing.md](docs/testing.md) describes the commands, the exit codes, the test table and the format of the twenty cases. Each expected result is written before its script first runs, never from the output.

## License

Copyright 2026 Ayush Verma. Licensed under the [Apache License 2.0](LICENSE).

## Dates in the history

Author dates on commits marked `Timeline: reconstructed` were assigned afterwards from planned effort. They do not show when the work was done. Committer dates do.
