# TynBase

TynBase gives an automated change to a PostgreSQL database its own disposable copy, then checks what it really did. The check covers the final rows and every row that a committed transaction touched, also when the change was undone before the end. The answer is PASS, FAIL or UNKNOWN. A gap in the evidence always gives UNKNOWN.

**Status: early development. Nothing here verifies a database yet.** The current step builds the test data, twenty known cases and an independent checker on unchanged PostgreSQL.

## Example

A change may touch order 7 only. In one transaction it sets order 7 to 1, sets order 8 to 1, then sets order 8 back to 0. The final rows look right. The answer must be FAIL, because order 8 was written.

## Tools

All versions and checksums are in [versions.toml](versions.toml): PostgreSQL 18.7, Rust 1.100.1 and Python 3.13.18 on Ubuntu 24.04. Pure logic also builds on macOS. Database tests need Linux.

## Commands

```sh
python tools/oracle/check.py <case>
tynbase-bench run <benchmark> --profile <id> --host <id> [--pairs <n>] [--inject delay:0.10|wrong-row]
```

The database connection comes from the standard `PGHOST`, `PGPORT`, `PGUSER` and `PGDATABASE` variables. Neither command takes a password as an argument.

| Exit code | Meaning |
|---:|---|
| 0 | The result matches what was expected |
| 1 | It does not match, or a limit is missed |
| 2 | Wrong usage or a missing prerequisite |
| 3 | Inconclusive |
| 4 | Unfinished. There is no verdict |

## Test table

`orders(id bigint primary key, status integer, pad text)` is generated with seed `20260926`. Orders 7 and 8 have status 0, order 9 has status NULL, and order 10 does not exist. The full size is 1 GiB. A size option makes a small one for functional tests.

## Case format `tyn-case/1`

Each case has a script `fixtures/kcases/kNN.sql` and a record `fixtures/kcases/kNN.json`. The record is written by hand and committed before the script first runs.

| Field | Content |
|---|---|
| `format`, `case`, `title` | `tyn-case/1`, for example `K02`, and one sentence |
| `allowed` | Keys the change may touch |
| `goal` | The final changes that were asked for |
| `changes` | The final changes that happen. `null` if they cannot be known |
| `committed_keys` | Every key written by a committed transaction. `null` if the evidence cannot show it |
| `script_writes` | Every key the script commits on an unchanged server. Always known. This checks the script itself |
| `verdict` | `PASS`, `FAIL` or `UNKNOWN` |
| `reason` | A stable name, or `null` for PASS |
| `fault` | `null`, or an object with `kind` and what the runner must do |

- `goal` and `changes` map a key to `[before, after]`. Keys are decimal strings in ascending order.
- A value is `absent`, `null`, or type and text such as `int4:0`. These three never compare as equal.
- Fault kinds: `client_timeout_before_write`, `client_timeout_after_commit`, `evidence_gap`, `writer_active`, `export_partial`, `regrade`, `extra_writer`.
- A script is plain SQL for `psql`, run by one session with autocommit on. A second session has its own file, `kNN.second.sql`.

## Dates in the history

Author dates on commits marked `Timeline: reconstructed` were assigned afterwards from planned effort. They do not show when the work was done. Committer dates do.
