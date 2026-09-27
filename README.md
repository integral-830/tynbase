# TynBase

TynBase gives an automated change to a PostgreSQL database its own disposable copy, then checks what it really did. The check covers the final rows and every row that a committed transaction touched, also when the change was undone before the end. The answer is PASS, FAIL or UNKNOWN. A gap in the evidence always gives UNKNOWN.

**Status: early development. Nothing here verifies a database yet.** The current step builds the test data, twenty known cases and an independent checker on unchanged PostgreSQL.

## Example

A change may touch order 7 only. In one transaction it sets order 7 to 1, sets order 8 to 1, then sets order 8 back to 0. The final rows look right. The answer must be FAIL, because order 8 was written.

## Tools

All versions and checksums are in [versions.toml](versions.toml): PostgreSQL 18.7, Rust 1.100.1 and Python 3.13.18 on Ubuntu 24.04. Pure logic also builds on macOS. Database tests need Linux.

## Tests

[docs/testing.md](docs/testing.md) describes the commands, the exit codes, the test table and the format of the twenty cases. Each expected result is written before its script first runs, never from the output.

## License

Copyright 2026 Ayush Verma. The source is public under the [PolyForm Strict License 1.0.0](LICENSE.md). In short, and the license text decides:

- You may use TynBase as it is for noncommercial purposes. Charities, schools, public research bodies and government institutions are included.
- You may not change it, build new works from it or distribute it.
- Commercial use, changes and distribution need written permission first. Open an issue in this repository to ask.

## Dates in the history

Author dates on commits marked `Timeline: reconstructed` were assigned afterwards from planned effort. They do not show when the work was done. Committer dates do.
