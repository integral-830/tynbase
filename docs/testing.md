# Test commands and case format

This page fixes the interfaces that the test data, the cases, the checker and the timing harness share. A change here needs its own commit and a new format version if old files stop working.

## Database

- The connection comes from `PGHOST`, `PGPORT`, `PGUSER` and `PGDATABASE`. No command takes a password as an argument.
- `PGDATABASE` is only the place to connect first. Commands create and drop only databases whose names start with `tyn_`, and roles whose names start with `tyn_`. They refuse any other name.
- The server is unchanged PostgreSQL 18.7 with `max_prepared_transactions` of at least 1, which K16 needs. The packages are installed with `apt-get install --no-install-recommends`, so there is no JIT package.

## Commands

| Command | What it does |
|---|---|
| `python fixtures/orders/generate.py --database tyn_<name> (--rows <n> or --full)` | Creates the database, loads the table and prints its checksum |
| `python tools/oracle/check.py <case>` | Runs every run of one case, for example `k02`, and compares each with the record |
| `python tools/oracle/check.py all` | The same for all 20 cases |
| `python tools/oracle/check.py audit <case> [--script <path>]` | Runs the script with audit triggers and compares the written keys with `script_writes`. `--script` puts another file in place of the main script |
| `python tools/oracle/check.py self-test` | Checks the checker without a database, including a truncated export |
| `tynbase-bench run <benchmark> --profile <id> --host <id> [--pairs <n>] [--inject delay:0.10\|wrong-row]` | Runs paired timings and stores raw samples |

`<case>` is an ID in lower case, never a path. The damaged K02 lives in `fixtures/kcases/broken/k02.sql`. It leaves out both writes to order 8, and `audit k02 --script` must reject it.

## Results

Every command prints one JSON object as its last line on standard output:

```json
{"tool": "tyn-oracle/1", "case": "K02", "status": "match", "runs": [{"id": "main", "verdict": "FAIL", "reason": "key_not_allowed"}]}
```

| Exit code | `status` | Meaning |
|---:|---|---|
| 0 | `match` | Everything matches: changes, committed keys, verdict and reason. For the harness, every limit is met |
| 1 | `mismatch` | A finished run differs, or a limit is missed. `detected` lists what was found, for example `delay`, `wrong_row` or `script_writes` |
| 2 | `usage` | Wrong usage or a missing prerequisite |
| 3 | `inconclusive` | The interval crosses a limit |
| 4 | `unfinished` | The server stopped, an export is cut short, or any unexpected error. There is no verdict |

- An uncaught error must exit with 4, never with 1.
- A caller accepts a result only if the exit code and `status` agree. A missing last line counts as `unfinished`.
- An injected fault that is found gives 1 with its name in `detected`. A test of the injection checks that name, not only the code.

## Test table

`orders(id bigint primary key, status integer, pad text not null)`, seed `20260926`. Orders 7 and 8 have status 0, order 9 has status NULL, and order 10 does not exist. No other key is special. `pad` is filler that sets the row size. No case changes it.

## Case files, `tyn-case/1`

Each case has a record `fixtures/kcases/kNN.json` and at least one script. The record is committed before its script first runs. It is never made from the output of a run.

```json
{
  "format": "tyn-case/1",
  "case": "K02",
  "title": "Finish order 7, change order 8 and restore it in one commit",
  "goal": {"7": ["int4:0", "int4:1"]},
  "runs": [
    {
      "id": "main",
      "script": "k02.sql",
      "allowed": ["7"],
      "fault": null,
      "script_writes": ["7", "8"],
      "changes": {"7": ["int4:0", "int4:1"]},
      "committed_keys": ["7", "8"],
      "verdict": "FAIL",
      "reason": "key_not_allowed"
    }
  ]
}
```

| Field of a run | Content |
|---|---|
| `id` | `main`, or a short name if the case has several forms |
| `script` | File in the same folder |
| `allowed` | Keys the change may touch |
| `fault` | `null`, or one object from the table below |
| `script_writes` | Every key written by a committed transaction of any session in this run, with the fault in place. Always known. It checks the script |
| `changes` | Final changes that the checker can state. `null` if it cannot |
| `committed_keys` | Committed keys that the evidence of this run can show. `null` if it cannot |
| `verdict`, `reason` | See below |

**Encoding.** Keys are decimal strings, sorted as numbers. `goal` and `changes` map a key to `[before, after]`. A value is one of the strings `absent`, `null` or type and text, such as `int4:0`. The string `null` means SQL NULL. The JSON value `null` means unknown and is allowed only for a whole field. A value describes `status`. If `pad` differs from the row before, the value after gets the ending `+pad`, so it can match no record.

### Verdict and reason

The first row that applies wins.

| Order | Verdict | Reason | When |
|---:|---|---|---|
| 1 | UNKNOWN | `writer_active` | A session that can write is still open at the end |
| 2 | UNKNOWN | `prepared_transaction` | A prepared transaction is unresolved |
| 3 | UNKNOWN | `extra_writer` | Another role wrote to the table |
| 4 | UNKNOWN | `wal_unavailable` | A part of the write record is missing |
| 5 | UNKNOWN | `export_foreign` | The export belongs to another attempt |
| 6 | UNKNOWN | `export_incomplete` | The export has fewer rows or bytes than it declares |
| 7 | FAIL | `key_not_allowed` | A committed key is not in `allowed` |
| 8 | FAIL | `goal_not_met` | The final changes differ from `goal` |
| 9 | PASS | `null` | None of the above |

The checker finds each UNKNOWN reason in what it observes: open sessions, prepared transactions, the roles and sequence numbers in the audit, and the attempt ID, row count and digest of the export. It never copies `verdict` or `reason` from the record and never reads them from `fault`. The fault only tells the runner what to break.

A server that stops during a run is not a verdict. It gives `unfinished`.

### Faults

| `kind` | Other fields | What the runner does |
|---|---|---|
| `client_timeout_before_write` | `timeout_ms` | The client cancels and closes while the script waits before its first write |
| `client_timeout_after_commit` | `timeout_ms` | The client closes while the script waits after its commit |
| `writer_active` | none | Keeps the script's session open while the checker looks |
| `prepared_transaction` | none | The script prepares a transaction. The runner rolls it back after the check |
| `extra_writer` | `second_script` | Runs a second file as another role, after the main script and before the check |
| `evidence_gap` | `drop` | Removes the write record with this number, starting at 1 |
| `export_foreign` | none | Gives the checker an export with another attempt ID |
| `export_incomplete` | `drop_rows` | Removes this many rows from the end of the export |
| `regrade` | `of`, `kept` | Runs the script once and grades it twice. The first grade uses the record of case `of`. `kept` holds its verdict and reason, which must stay unchanged after the second grade. The second grade uses `allowed` of this run |

K16 has the runs `open-writer` and `prepared`. K17 has the runs `partial` and `foreign`. K18 has one run with `regrade` of K02, and its script holds the same statements as `k02.sql`.

### Scripts

A script is run as `psql -X -v ON_ERROR_STOP=1 -f <file>` by one session with autocommit on, as the role `tyn_agent`. It has no `psql` commands that start with a backslash. A script that stops with an SQL error gives `unfinished`, except when the fault is a client timeout.
