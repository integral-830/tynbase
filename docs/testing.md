# Test commands and case format

This page fixes the interfaces that the test data, the cases, the checker and the timing harness share. A change here needs its own commit and a new format version if old files stop working.

## Database

- The connection comes from `PGHOST`, `PGPORT`, `PGUSER` and `PGDATABASE`. No command takes a password as an argument. A password, if the server asks for one, comes from `PGPASSWORD`.
- `PGDATABASE` is only the place to connect first. Commands create and drop only databases whose names start with `tyn_`, and roles whose names start with `tyn_`. They refuse any other name.
- The server is unchanged PostgreSQL 18.7 with `max_prepared_transactions` of at least 1, which K16 needs. The packages are installed with `apt-get install --no-install-recommends`, so there is no JIT package.

The checker logs in as `tyn_writer`, and as `tyn_other` for the second writer of `extra_writer`. Both need a login without a password prompt, and one server takes one checker at a time.

## Commands

| Command | What it does |
|---|---|
| `python fixtures/orders/generate.py --database tyn_<name> (--rows <n> or --full)` | Creates the database, loads the table and prints its checksum |
| `python fixtures/kcases/validate.py [self-test]` | Checks the case records against this page. No database |
| `python tools/oracle/check.py <case> [--tamper <file.sql>]` | Runs every run of one case, for example `k02`, and compares each with the record. `--tamper` runs the file as the table owner after the script and before the export, to prove that a wrong row is noticed. The audit is read before this file runs. A case whose record states `changes` as `null` refuses it with exit 2 |
| `python tools/oracle/check.py all` | The same for all 20 cases |
| `python tools/oracle/check.py audit <case> [--script <path>]` | Runs the script with audit triggers and compares the written keys with `script_writes`. `--script` puts another file in place of the main script |
| `python tools/oracle/check.py self-test` | Checks the checker without a database, including a truncated export |
| `tynbase-bench run <benchmark> --profile <id> --host <id> --database tyn_<name> [--pairs <n>] [--seconds <n>] [--inject delay:0.10\|wrong-row] [--beside <port>]` | Run from the repository root. Benchmarks are `BM-00` with profile `P0`, and `fixture-load`. `BM-00` runs paired timings against a database made by `generate.py`, changes `status` there and stores raw samples. A full run is 10 pairs, each side warmed up for 60 s and measured for 300 s, or for 30 s with `--inject delay:0.10`. Server CPU time and kernel are read over the connection from `/proc` on the database host, which needs Linux and a superuser, or a role that may execute `pg_ls_dir` and `pg_read_file` on server files. The harness may run on another host, and the record names the two kernels apart. With `--inject wrong-row` it uses no database of its own and connects to `PGDATABASE` only to record the server facts. `fixture-load` drops and loads that database `--pairs` times, 30 by default, at 1 GiB, or with `--seconds` at 10,000 rows. `--seconds` shortens each run for a functional test. A shortened run is never evidence for a limit. `--beside` is described [below](#side-by-side-runs) |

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
| 2 | `usage` | Wrong usage or a missing prerequisite, such as no server at the start |
| 3 | `inconclusive` | The interval crosses a limit |
| 4 | `unfinished` | The server stopped, the export command itself failed, or any unexpected error. There is no verdict |

- An uncaught error must exit with 4, never with 1.
- `all` exits with 4 if any case is unfinished, else 2, else 1, else 0. Its last line lists the status of each case.
- A caller accepts a result only if the exit code and `status` agree. A missing last line counts as `unfinished`.
- With `--tamper`, final changes that differ from the record give `mismatch` with `wrong_row` in `detected`. `--inject wrong-row` runs case `k01` through the checker with this option. It tests that a wrong row is noticed and does not touch the timed database.
- An injected fault that is found gives 1 with its name in `detected`. A test of the injection checks that name, not only the code.

## Test table

`orders(id bigint primary key, status integer, pad text not null)`, seed `20260926`. Orders 7 and 8 have status 0, order 9 has status NULL, and order 10 does not exist. No other key is special. `pad` is filler that sets the row size. No case changes it. For a row that existed before, `+pad` is added when its `pad` changed. A key that did not exist before gets `+pad` unless its `pad` equals that of a row that disappeared, as in a key move.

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
| `changes` | Final changes. `null` for some UNKNOWN reasons, see below |
| `committed_keys` | Keys written by committed transactions, as the evidence shows them. `null` for every UNKNOWN reason |
| `verdict`, `reason` | See below |

**Encoding.** Keys are decimal strings, sorted as numbers. `goal` and `changes` map a key to `[before, after]`. A value is one of the strings `absent`, `null` or type and text, such as `int4:0`. The string `null` means SQL NULL. The JSON value `null` means unknown and is allowed only for a whole field. A value describes `status`. If `pad` differs from the row before, the value after gets the ending `+pad`, so it can match no record.

### Verdict and reason

The first row that applies wins.

| Order | Verdict | Reason | When |
|---:|---|---|---|
| 1 | UNKNOWN | `writer_active` | A session that can write is still open at the end |
| 2 | UNKNOWN | `prepared_transaction` | A prepared transaction is unresolved |
| 3 | UNKNOWN | `extra_writer` | The audit holds a write by another login role |
| 4 | UNKNOWN | `wal_unavailable` | The audit holds fewer records than its counter says |
| 5 | UNKNOWN | `export_foreign` | The export belongs to another attempt |
| 6 | UNKNOWN | `export_incomplete` | The export finished, but its row count, size or digest differs from what it declares |
| 7 | FAIL | `key_not_allowed` | A committed key is not in `allowed` |
| 8 | FAIL | `goal_not_met` | The final changes differ from `goal` |
| 9 | PASS | `null` | None of the above |

Each UNKNOWN reason fixes which facts a record may state. For `extra_writer` and `wal_unavailable`, `changes` holds the real final changes, because both tables can still be compared. For the other four, `changes` is `null`. `committed_keys` is `null` for all six, even where the audit happens to show some keys.

The checker finds each UNKNOWN reason in what it observes: open sessions, prepared transactions, the login roles and the counter in the audit, and the attempt ID, row count and digest of the export. It never copies `verdict` or `reason` from the record and never reads them from `fault`. The fault only tells the runner what to break.

A server that stops during a run is not a verdict. It gives `unfinished`.

### Audit

- `AFTER` row triggers write one record for each inserted, updated or deleted row, in the same transaction. A record holds a number, `session_user`, the operation, and the key before and after. An update that moves a key counts for both keys. A `BEFORE` trigger is not allowed, because it also fires for an insert that `ON CONFLICT DO NOTHING` then skips, as in K09.
- The number comes from a counter row that the trigger updates in the same transaction. A sequence is not allowed, because it keeps numbers from aborted writes, and K06 and K07 would then look incomplete.
- After the run the counter must equal the number of records. A missing record is a gap even if it was the only one.
- The records are in `tyn_audit.record(n, login, op, key_before, key_after)` and the counter in `tyn_audit.counter(n)`. `op` is `INSERT`, `UPDATE` or `DELETE`.
- The owner of `orders` installs and removes the audit with `psql -X -v ON_ERROR_STOP=1 -f` and `fixtures/orders/audit.sql` or `audit_remove.sql`.
- The runner creates the role `tyn_writer` and grants it only `SELECT`, `INSERT`, `UPDATE` and `DELETE` on `orders`. `TRUNCATE` is not recorded, so no audited role may have it.
- Writers wait for each other on the counter row, so a case must not need two writers at once while the audit is on.
- The writer role can neither read nor change the audit tables.
- The audit never runs in a timed test.

### End of a run

The runner waits until every session of the script has left `pg_stat_activity` before it checks anything. After a client timeout it also cancels the statement, because the server can go on after its client is gone. If a session is still there after 30 seconds, the result is `unfinished`. Only `writer_active` skips this wait. The checker leaves its own sessions out of the count.

### Faults

| `kind` | Other fields | What the runner does |
|---|---|---|
| `client_timeout_before_write` | `timeout_ms` | The client cancels and closes while the script waits before its first write, outside a transaction |
| `client_timeout_after_commit` | `timeout_ms` | The client closes while the script waits after its commit |
| `writer_active` | none | Keeps the script's session open while the checker looks |
| `prepared_transaction` | none | The script prepares a transaction. The runner rolls it back after the check |
| `extra_writer` | `second_script` | Runs a second file as another role, after the main script and before the check |
| `evidence_gap` | `drop` | Removes the write record with this number, starting at 1 |
| `export_foreign` | none | Gives the checker an export with another attempt ID |
| `export_incomplete` | `drop_rows` | Removes this many rows from the end of the export |
| `regrade` | `of`, `kept` | Runs the script once and grades it twice. The first grade uses the record of case `of`, written as `K02`. `kept` holds its verdict and reason, which must stay unchanged after the second grade. The second grade uses `allowed` of this run |

K16 has the runs `open-writer` and `prepared`. K17 has the runs `partial` and `foreign`. K18 has one run with `regrade` of K02, and its script holds the same statements as `k02.sql`.

### Scripts

A script is run as `psql -X -v ON_ERROR_STOP=1 -f <file>` by one session with autocommit on, as the role `tyn_writer`. It has no `psql` commands that start with a backslash. A script that stops with an SQL error gives `unfinished`, except when the fault is a client timeout.

## Run records and comparison, `tyn-run/1`

A paired session runs two builds, A and B, in turn. It leaves one record for each in the same folder, `record-a.json` and `record-b.json`, beside the raw samples. A record is one JSON object. Every field below must be present. A value that cannot be measured is `null`. A record with a missing field, an unknown `format` or a wrong type is refused.

| Field | Content |
|---|---|
| `format` | `tyn-run/1` |
| `run_id`, `session_id`, `side` | Names of this record and of the session it shares with the other side. `side` is `a` or `b` |
| `step`, `benchmark`, `budget_rows`, `profile` | For example `S001`, `BM-00`, `["BM-00.a"]`, `P0`. A detection session has `["BM-00.b"]` and a side-by-side one `["side-by-side"]` |
| `host` | Object with `type` and `kernel` |
| `build`, `baseline` | Objects with `sha` and `sha256` of the program, or `null` |
| `config_sha256`, `fixture_seed`, `cache_state` | |
| `started_unix_ms`, `ended_unix_ms`, `state` | `state` is `finished` or `failed`. An interrupted run is `failed` and is kept |
| `pair_order`, `pairs` | Order of the sides, and one entry per finished trial: `{"pair": 1, "metrics": {...}}` |
| `raw_samples` | List of `{"file", "sha256"}` |
| `failures`, `censored`, `scheduled` | Counts by kind, the number of censored or skipped requests, and the number of requests planned. `scheduled` may be `null` |
| `not_evidence` | List of reasons why this run may not be used to judge a limit, such as a debug build, `fsync` off, a shortened run, a side with fewer than 100,000 commits or servers that are not pinned apart. Empty when there is none |
| `cpu_seconds`, `peak_memory_bytes`, `log_bytes`, `disk_bytes`, `network_bytes`, `price_usd_per_hour` | |
| `step_change`, `cumulative_change`, `margin_over_rival`, `interval`, `verdict`, `reviewer` | Filled when judged, else `null` |

`metrics` holds numbers in microseconds or bytes: `commit_p50_us`, `commit_p95_us`, `commit_p99_us`, `commit_mean_us`, `cpu_us_per_commit`, `log_bytes_per_commit`. `commit_p99_us` is `null` for fewer than 10,000 samples.

The `run.json` of a paired run also holds `record_write_ms` and `record_digest_ms`: the longest time one run added for writing the two record files, and for the digest of its raw samples. Both are outside the timed section. Writing the run record must add under 1 ms per run, and `ci/run accept S001` leaves a slower write open. That limit covers the record files only. The raw samples are saved and their digest goes into the record, but the time of the digest is not counted in the 1 ms.

### Side-by-side runs

`run BM-00 ... --beside <port>` uses a second server on that port of `PGHOST`, with the same database, version and settings. Both servers are loaded at the same time, one thread each. In an `AB` pair side A runs on the server of `PGPORT` and B on the second, and `BA` swaps them. A full run is 30 pairs. Each server, its child processes included, must be allowed only on physical cores that the other may not use. The harness checks this before and after the run and records the CPUs as `cores` in `run.json`; otherwise the run is no evidence. It does not pin anything itself. Only mean commit time and CPU per commit judge such a run, never p99 or disk effects.

### `tynbase-bench compare <record-a> <record-b> [<record-a> <record-b>]...`

A is the reference and B the candidate. Pairs are matched by `pair`. The records must share `session_id`, `benchmark`, `profile`, `host`, `config_sha256` and `fixture_seed`, have sides `a` and `b`, and hold the same pair numbers, each once. Otherwise the answer is `usage`, exit 2.

Each further couple of files is another session, and all pairs are judged as one set, such as p99 over three groups of 10. Every session must be given once and share `benchmark`, `profile`, `host`, `step`, `budget_rows`, `cache_state`, `config_sha256`, `fixture_seed` and the two builds. A `failed` record or a reason against any of them counts for the whole set. For side-by-side records only `commit_mean_us` and `cpu_us_per_commit` are reported and decide.

The interval rules are those of the run protocol. Below 30 pairs, a t interval on the logarithm of each pair ratio. From 30, the standard error of a paired bootstrap with 10,000 resamples and seed `20260926`. Critical values for three looks are 2.93 from 10 pairs, 2.54 from 30 and 2.43 from 120. With fewer than 10 pairs, or with a `failed` record, the answer is `inconclusive` whatever the numbers say. `pair_order` holds `AB` or `BA` for each pair, `failures` is an object of counts and `fixture_seed` is an integer.

The last line holds `status`, `verdict` and `metrics`, with `estimate`, `low`, `high` and `half_width` for each metric as ratios minus one. `half_width` is half of `high - low`. A refused comparison has no `verdict`. A session that was interrupted inside a pair gives `inconclusive`, because a `failed` record is judged before the pairs are matched. Only `commit_p99_us`, `commit_mean_us`, `commit_p50_us` and `cpu_us_per_commit` decide. The other two are reported. A metric that is `null` or absent is missing.

The BM-02.b and BM-02.d contrasts use paired differences in original units. They get their own command at S006.

| `verdict` | `status`, exit | When |
|---|---|---|
| `no_difference` | `match`, 0 | Every deciding interval holds zero and lies wholly inside its limit, from minus the limit to the limit, and both records finished. The limits are 3% for `commit_p99_us` and 1% for `commit_mean_us`, `commit_p50_us` and `cpu_us_per_commit`. The half-width that BM-00.a asks for is read from the output |
| `difference` | `mismatch`, 1 | Some deciding interval lies wholly beyond its limit: `low` above the limit or `high` below minus the limit. The limits are those of the half-width |
| `inconclusive` | `inconclusive`, 3 | Anything else, including a `failed` record, missing metrics or too few pairs |

The answer is also `inconclusive`, whatever the numbers say, when either record has a `not_evidence` reason, or when its `censored` count is above 0.1% of `scheduled` (or above zero while `scheduled` is `null`). Such a run has lost part of its slowest tail.

One exception: in a detection session (`BM-00.b`) the reason "a run has fewer than 100000 commits" still allows `difference`. It never allows `no_difference`.

The two records must also agree on `step`, `budget_rows`, `cache_state` and `pair_order`. In a `finished` record `pair_order` has one entry per pair. A metric that is zero, negative or not finite, or whose ratio is not finite, is missing.
