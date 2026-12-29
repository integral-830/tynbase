# Results

What was tested, on which machine, and what came out. Last update: 30 December 2026.

**In short:** every correctness check of S002 to S006 that is due, and can be judged without a speed result, passes on PostgreSQL 18.7 and ZFS, in one run of one revision. The tool itself does not give PASS or FAIL yet. Two comparisons with other products were not run. All speed limits are still open, and the speed measurements are too noisy to prove one.

## Progress

| Step | What it adds | Correctness | Speed |
|---|---|---|---|
| S000 | Test data, twenty known cases, independent checker | Accepted | Open: noise above the limit |
| S001 | Run records and comparison | Passes | Not measured |
| S002 | Seed database on ZFS, signed manifest | Passes | First figures, not a pass |
| S003 | One branch per trial | Passes | First figures, not a pass |
| S004 | Capture from the log | Passes | Log size passes, rest not measured |
| S005 | Reduce the log to net changes | Passes | Not measured |
| S006 | Comparison with trigger ledgers | Passes; recheck of earlier steps and undo not judged; two comparisons not run | Not measured, so no method is chosen yet |

*Passes* means that no correctness check of the step that is due is wrong or open. *Accepted* means that the step was also reviewed as a whole. Only S000 has that.

## Correctness on ZFS, S002 to S006

30 December 2026, revision `799f01b`, one virtual machine with 8 vCPU, 16 GB and ZFS 2.4.5. All steps used the same revision and the same host. Values: [2026-12-30-zfs.json](results/2026-12-30-zfs.json).

| Outcome | Checks |
|---|---:|
| Match | 97 |
| Wrong | 0 |
| Open | 0 |
| Not measured, because it is about speed | 17 |
| Not measured: the S006 recheck of earlier steps, and its undo | 2 |
| Not run | 2 |
| Not due before S010 | 1 |

The S006 recheck of earlier steps and its undo need timing results that do not exist yet. The undo run itself was made and its rollback matched, but it is not counted.

| Step | What was checked |
|---|---|
| S002 | Seed signatures and their refusals, PostgreSQL's own regression suite, undo to the build before |
| S003 | 100 branch cycles with an unchanged seed, crash drills, false startup evidence, undo |
| S004 | Fifteen known cases, disk quota reached during a read, crash before the seal, trigger controls, undo |
| S005 | Fifteen known cases, random histories, same facts from the log and the ledgers, undo |
| S006 | Fifteen known cases with four capture methods, foreign keys, triggers, a gap in a ledger, protection of the ledger, a kill after commit |

### The four capture methods

The log is the present method of TynBase. The key, append and summary ledgers use triggers. The tool gives no verdict yet: test code applies the same rule to what each method captured. All four give the planned verdict in 15 of 15 cases:

| Verdict | Cases |
|---|---|
| PASS | K01, K06, K07, K08, K09, K14 |
| FAIL | K02, K03, K04, K05, K10, K11, K12, K13, K19 |

- **A limit of the summary ledger:** a statement that changes one row more than once is refused with error 21000 and rolled back, so the application's statement fails. Seen in case N21, where a delete sets two `ON DELETE SET NULL` keys of one row. The summary method answers FAIL because the change did not happen. The log, key and append methods record the change and answer FAIL because it is not allowed.
- **A plain trigger that forbids the write (R4)** was tried on K01 to K05. It allows K01 and blocks K02 to K05.
- **Not run:** pg_rowbranch 0.1.2 (G09), because its source is not verified, and Chronos DB 0.9.5 (R6), because the pinned version could not be verified. Nothing is claimed against either.

An earlier run on the same day, at revision `5295dbf`, had one wrong check in S004: the checker also asked for a record of a trigger that belongs to the application. The checker was corrected and the whole run was repeated. The two comparisons that were not run were still open then. The product code is the same in both runs.

## Correctness on PostgreSQL alone

29 December 2026. The tested code is revision `8690592`, except for one comment line changed after the run. Values: [2026-12-29-postgresql.json](results/2026-12-29-postgresql.json).

| Check | Result |
|---|---|
| PostgreSQL's own regression suite | 235 scheduled tests, pass |
| Twenty known cases on unchanged PostgreSQL | 20 of 20 |
| Wrong rows put in on purpose | 10 of 10 caught |
| Cases that S005 can decide, through our capture and reducer | 15 of 15, and a large-value case (G04) |
| Log, append ledger and key ledger give the same facts | 16 of 16 cases |
| Random histories against a full-table model | 100,000, no difference |
| Reducer with one safety check removed | Fails, as it must |
| K01 and K02 again on the build before each step | Pass |

Cases K15 to K18 and K20 need parts that later steps build. They are not counted as passed.

## Log size per updated row

An update that stays on its page, full old row in the log. The limit is 2 x row width + 120 bytes.

| Row width | Mean | Limit |
|---:|---:|---:|
| 16 | 104 | 152 |
| 40 | 152 | 200 |
| 100 | 272 | 320 |
| 400 | 875 | 920 |
| 1000 | 2075 | 2120 |

1,000 updates for each width. All are under the limit.

## First ZFS figures

28 December 2026, revision `741fc42`, database host with 4 vCPU, 32 GiB and local NVMe. Both runs are recorded as **inconclusive**, because the comparison with a baseline is missing.

| Measured | Result | Limit |
|---|---:|---:|
| Slowest of 5 seed builds, prepare time | 1.36 s | 60 s |
| p95 of 200 branch starts, to the first checked write | 548 ms (interval 545 to 565 ms) | 1,500 ms |
| Seed checksum after 100 branch cycles | unchanged | unchanged |

## Noise: not solved

Two equal servers are timed against each other. Before a speed claim, the uncertainty must be small. It is not. Ten pairs of 300 s, 28 December 2026:

| Figure | Uncertainty | Limit |
|---|---:|---:|
| Slowest 1% of commits (p99) | ±74% | ±3% |
| Mean commit | ±17.9% | ±1% |
| Median commit | ±2.3% | ±1% |
| CPU per commit | ±9.9% | ±1% |

- Slow commits came in bursts every 5.12 s, the same period as the ZFS flush. This is a match in time, not a proven cause.
- Shorter runs with other ZFS settings made the bursts smaller and more frequent. None met the limits.
- A 10% delay put in on purpose was found in 6 of 7 full runs. The seventh was inconclusive. The plan asks for ten, so this check is open.
- An earlier run skipped more than 0.1% of its requests. Holding CPU sleep states off removed that in the 300 s run above.

## Not shown yet

- PASS or FAIL from the tool itself.
- Any limit on speed or CPU, and which capture method costs least.
- Anything against pg_rowbranch or Chronos DB.
- Loss of a host, many trials at once, or a customer workload.

## Checksums of the tested revision

| What | Value |
|---|---|
| Commit | `799f01b5ad925dde690e5bcf6f767a1caced08ce` |
| Git tree | `45ee9c8550aedc3eb6636105b23edd7329646aaa` |
| SHA-256 of the source archive | `7e5632996108b03b6b726b56cd385c9cbaef1f3bf35cff3f34b44c232b34d33c` |

Check them in a clone:

```sh
git rev-parse 799f01b^{tree}
git archive --format=tar 799f01b | sha256sum
```

The archive value was made with Git 2.56.1. Another version may write the archive differently; the tree value does not change.

## Raw logs

The raw logs are kept outside this repository. These SHA-256 values fix their content, so that a copy given later can be checked.

| Run | SHA-256 |
|---|---|
| ZFS run, 30 December, logs and results | `fe6a40033737ed28c4afa1f039b600cd097aa2b2a3eaa56f62e7c63a2648d901` |
| ZFS run, 30 December, S006 case files without the table exports | `5fb58cb4c52c747c6a669b68a8f674d548c0adc07eabe0668c98f8c590fac493` |
| ZFS run, 30 December, checksum list of the 148 table exports | `28c0734dcc228bbe3f20a586284ee523aaa94ef4fb412e657f505ae4f2560d5e` |
| PostgreSQL run, 29 December, list of all 428 files | `6269ca6bb53db321c30cebc4e8abdc00ad18b2b6db109f56364398fbe66bebf8` |
| Noise run, ten pairs of 300 s, 28 December | `ddae02ee0252613cd816635d3ae11ae9ad9c83bfa16b14ceea2ea8adfabd5524` |
| Seed builds, 28 December | `7b53242349397b6d9a41ba049444db4711dd7e5b1f26bb6456226f6bc33157d1` |
| Branch starts, 28 December | `2c8e7e98d45105209ba0675f28180960de6cd3a37280044686df900cb883b739` |
| Shorter noise runs with other settings, 28 December | `0fb2894d344e09ea6f42eb9a030b0fce9b4088051fa170f6e70bc9ed52832d6d` |
| Earlier noise run with skipped requests, 27 December | `e9ef617b29cb382ea7abf51af948ad0c14d46f25d5f6f85952817cedd63fcbef` |

[testing.md](testing.md) says how to run the checks yourself.
