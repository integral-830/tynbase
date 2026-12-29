# TynBase

TynBase gives an automated change to a PostgreSQL database its own disposable copy, then checks what it really did. The check covers the final rows and every row that a committed transaction touched, also when the change was undone before the end. The answer is PASS, FAIL or UNKNOWN. A gap in the evidence always gives UNKNOWN.

**Status: early development, not ready for use.** The log capture and the reducer give the right answer in every known case that they can decide so far, on PostgreSQL 18.7. The checks on ZFS and all speed limits are still open. See the [results](docs/results.md).

| Look for | Page |
|---|---|
| Test results and what is still open | [docs/results.md](docs/results.md) |
| Everything else | [docs/README.md](docs/README.md) |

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
