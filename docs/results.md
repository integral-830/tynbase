# Results

What was tested, on which machine, and what came out. Last update: 29 December 2026.

**In short:** no wrong result is open in the checks that ran on PostgreSQL 18.7. The ZFS checks of S002 to S005 and all speed limits are still open. The speed measurements are too noisy to prove a limit.

## Progress

| Step | What it adds | Correctness | Speed |
|---|---|---|---|
| S000 | Test data, twenty known cases, independent checker | Accepted | Open: noise above the limit |
| S001 | Run records and comparison | Passes | Not measured |
| S002 | Seed database on ZFS, signed manifest | PostgreSQL part passes, ZFS part open | First figures, not a pass |
| S003 | One branch per trial | PostgreSQL part passes, ZFS part open | First figures, not a pass |
| S004 | Capture from the log | No mismatch, one trigger check and the ZFS part open | Log size passes, rest not measured |
| S005 | Reduce the log to net changes | PostgreSQL part passes, ZFS part open | Not measured |
| S006 | Comparison with trigger ledgers | Built, not run | Not run |

*Accepted* means that every correctness check of the step ran and was reviewed. Only S000 has that.

## Correctness on PostgreSQL 18.7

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

- S002 to S005 on ZFS with the present code, and the crash cases there.
- Any limit on speed or CPU, and any comparison with trigger ledgers.
- Loss of a host, many trials at once, or a customer workload.

## Raw logs

The raw logs are kept outside this repository. These SHA-256 values fix their content, so that a copy given later can be checked.

| Run | SHA-256 |
|---|---|
| PostgreSQL run, 29 December, list of all 428 files | `6269ca6bb53db321c30cebc4e8abdc00ad18b2b6db109f56364398fbe66bebf8` |
| Noise run, ten pairs of 300 s, 28 December | `ddae02ee0252613cd816635d3ae11ae9ad9c83bfa16b14ceea2ea8adfabd5524` |
| Seed builds, 28 December | `7b53242349397b6d9a41ba049444db4711dd7e5b1f26bb6456226f6bc33157d1` |
| Branch starts, 28 December | `2c8e7e98d45105209ba0675f28180960de6cd3a37280044686df900cb883b739` |
| Shorter noise runs with other settings, 28 December | `0fb2894d344e09ea6f42eb9a030b0fce9b4088051fa170f6e70bc9ed52832d6d` |
| Earlier noise run with skipped requests, 27 December | `e9ef617b29cb382ea7abf51af948ad0c14d46f25d5f6f85952817cedd63fcbef` |

[testing.md](testing.md) says how to run the checks yourself.
