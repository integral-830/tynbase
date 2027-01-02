<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/brand/logo-dark.png">
  <img src="docs/brand/logo-light.png" alt="TynBase" width="239">
</picture>

**[Try Interactive Demo](https://integral-830.github.io/tynbase/#example-report)** · [Join Early Access](https://integral-830.github.io/tynbase/early-access/?from=github) · [Become a Design Partner](https://integral-830.github.io/tynbase/design-partners/?from=github) · [Website](https://integral-830.github.io/tynbase/) · [Engineering journal](https://integral-830.github.io/tynbase/blog/) · [Contributing](CONTRIBUTING.md)

TynBase is an early-stage project for checking automated changes to PostgreSQL. The goal is to give each trial a disposable database and check both the final rows and the keys written by committed transactions.

**Start here.** This branch includes twenty cases and an independent test checker. Built-in policy evaluation is still under development. [Run the first checks with Python](CONTRIBUTING.md#run-your-first-checks) or [compare three cases](CONTRIBUTING.md#follow-a-change-through-the-checker).

## How TynBase checks a change

The [design](https://github.com/tynbasedb/tynbase/discussions/56) gives each trial a writable PostgreSQL branch from a clean ZFS snapshot. The diagram shows the intended flow. You can explore the verification step today with the [independent checker](tools/oracle/check.py).

```mermaid
flowchart TD
    accTitle: How a PostgreSQL trial is verified
    accDescr: A trial runs SQL on a disposable branch. The checker compares final changes with the goal and committed writes with the allowed keys. Incomplete evidence yields UNKNOWN.
    seed["Clean ZFS snapshot"] --> branch[("PostgreSQL trial branch")]
    sql["Proposed SQL"] --> branch
    branch --> rows["Final row changes"]
    branch --> keys["Keys written by commits"]
    rows --> check["Check evidence, goal and permissions"]
    keys --> check
    check --> pass["PASS"]
    check --> fail["FAIL"]
    check --> unknown["UNKNOWN"]
```

In [case K02](fixtures/kcases/k02.sql), only writes to order 7 are allowed. The transaction updates order 7, updates order 8, then restores order 8 before committing. The final rows match the goal, but the committed transaction wrote **both 7 and 8**. The [verdict](fixtures/kcases/k02.json) is `FAIL` because order 8 was off limits.

If the evidence is incomplete, the checker returns `UNKNOWN` even when the final rows look right.

## Tools

All versions and checksums are in [versions.toml](versions.toml): PostgreSQL 18.7, Rust 1.100.1 and Python 3.13.18 on Ubuntu 24.04. Pure logic also builds on macOS. Database tests need Linux.

## Tests

[docs/testing.md](docs/testing.md) describes the commands, the exit codes, the test table and the format of the twenty cases. Each expected result is written before its script first runs, never from the output.

## Releases

[Changelog](CHANGELOG.md) · [Versioning and release guide](docs/releases.md)

## License

Copyright 2026 Ayush Verma. Licensed under the [Apache License 2.0](LICENSE).

## Dates in the history

Author dates on commits marked `Timeline: reconstructed` were assigned afterwards from planned effort. They do not show when the work was done. Committer dates do.
