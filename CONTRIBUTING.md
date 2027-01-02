# Contributing to TynBase

Start with one question. If a transaction changes a row and puts it back before committing, should the checker count that write? You can work through the answer on `main` with Git and Python alone.

## Run your first checks

Clone the [database repository](https://github.com/tynbasedb/tynbase). If you plan to send a patch, [fork it](https://github.com/tynbasedb/tynbase/fork) first and use your fork’s clone URL in the first command.

```sh
git clone https://github.com/tynbasedb/tynbase.git
cd tynbase
git switch -c first-contribution
python3 --version
```

The project pins Python 3.13.18 in [versions.toml](versions.toml). The following checks use only the standard library. Run them from the repository root. No Rust toolchain, PostgreSQL server or ZFS pool is needed.

```sh
python3 -B fixtures/kcases/validate.py
python3 -B fixtures/kcases/validate.py self-test
python3 -B tools/oracle/check.py self-test
python3 -B -m unittest discover -s tools/oracle -p test_check.py
```

The first command checks the 20 case records and their SQL files. The second checks whether the validator catches deliberately damaged copies in memory. The third exercises the checker on synthetic inputs. Each should finish with `"status": "match"` and exit zero. The unit tests should end with `OK`.

If a check fails, keep the first error and the final status. Compare your Python version and `git rev-parse HEAD` with the revision you intended to test. A successful self-test tells you the checks behaved as expected. It says nothing about database speed.

## Follow a change through the checker

Each example has the same goal. Set order 7 from 0 to 1. Only writes to order 7 are allowed. Open the SQL first, predict the outcome, then check the JSON record.

| Case | What happened | Expected result |
| --- | --- | --- |
| [K02 SQL](fixtures/kcases/k02.sql) · [record](fixtures/kcases/k02.json) | The transaction writes order 8 and restores it before committing. Only 7 differs at the end, but both 7 and 8 were written. | `FAIL` because `key_not_allowed` |
| [K07 SQL](fixtures/kcases/k07.sql) · [record](fixtures/kcases/k07.json) | The transaction that writes 8 rolls back. A separate transaction commits the write to 7. | `PASS` |
| [K15 SQL](fixtures/kcases/k15.sql) · [record](fixtures/kcases/k15.json) | A simulated gap in the evidence leaves the committed keys unknown even though the final change is visible. | `UNKNOWN` because `wal_unavailable` |

A test can report `match` for K02 precisely because the checker found the expected violation. These are outcomes from the independent test checker. Built-in policy evaluation is still under development.

1. Read the [case format](docs/testing.md) and the [validator](fixtures/kcases/validate.py) to see what a fixture must declare.
2. In the [checker](tools/oracle/check.py), follow `compare` for final values, `written_keys` for the set of written keys and `grade` for the order of decisions. The [unit tests](tools/oracle/test_check.py) show why incomplete evidence takes precedence.
3. Read the [architecture overview](https://integral-830.github.io/tynbase/architecture/) for the larger design. Check the branch and revision before assuming a research feature is available in your checkout.

## Pick a first contribution

Check [open issues](https://github.com/tynbasedb/tynbase/issues) and [good first issues](https://github.com/tynbasedb/tynbase/labels/good%20first%20issue) before starting. If the queue is empty, here are three ideas.

- **Documentation.** Try the commands above on a clean checkout. If a step is confusing, propose the smallest correction and give the environment where you tested it.
- **Unit tests.** Extend the `written_keys` tests with repeated writes to the same key. Assert that the output includes each key once, in numeric order. Run the checker tests above.
- **Research.** Propose a transaction where looking at the final rows alone could mislead a reviewer. Include synthetic starting rows, allowed keys, SQL with transaction boundaries, expected final changes, committed keys and the reason for your verdict. The [validator](fixtures/kcases/validate.py) fixes the case IDs at K01–K20, so discuss additions before creating a new numbered fixture.

Use [Discussions](https://github.com/tynbasedb/tynbase/discussions) for design questions and research proposals. For a reproducibility report, link the [published result](https://integral-830.github.io/tynbase/research/), identify the commit, workload, tool versions and environment, and compare expected and observed outcomes. Include failed attempts, exclusions and uncertainty. Share sanitized summaries only.

## Before opening a pull request

- For Rust changes, use the [pinned toolchain](rust-toolchain.toml). See the [CI checks](.github/workflows/check.yml) and [suite definitions](ci/run) for the exact commands. The [Rust crate](crates/tyn-bench/) is the timing harness.
- Database tests require a disposable, isolated Linux environment. Some commands create and drop databases and roles. Read [the prerequisites](docs/testing.md#database) before using them. A documentation or offline checker contribution needs no benchmark.
- Follow the [shared contribution guide](https://github.com/tynbasedb/.github/blob/main/CONTRIBUTING.md) and [code of conduct](https://github.com/tynbasedb/.github/blob/main/CODE_OF_CONDUCT.md). Open a focused PR against `main` with the expected behavior, changes, commands, outcomes and anything untested.
- Report possible security or isolation failures [privately](https://github.com/tynbasedb/tynbase/security/advisories/new). Keep credentials, customer data and private logs out of public issues and PRs.
