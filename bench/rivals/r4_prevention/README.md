# R4 plain write prevention

This control permits writes to key 7 only. A BEFORE row trigger rejects a
statement that tries to insert, update (even a no-op), delete or move a
different key. It rejects the attempt rather than silently filtering rows.
The restricted writer cannot disable the trigger or truncate the table.
The control deliberately collects no touched-key ledger.

Use a newly loaded, disposable PostgreSQL 18.7 database named
`tyn_r4_<unique suffix>` on a supplied host. Load the S000 orders fixture,
use its controller and restricted `tyn_owner` (NOLOGIN) and `tyn_agent`
roles, and configure a local libpq service for the controller. The controller
must be a superuser on this disposable database. The runner installs the rule
only in that database, executes each existing K SQL file as the writer and
observes the durable table after the connection exits.

```sh
python3 -B bench/rivals/r4_prevention/run.py k01 \
  --service disposable_r4 --output k01.json
```

Repeat for k02, k03, k04 and k05 on separate fresh fixture databases. Save
their source fixture receipts, version, setup duration and observed prevention
verdict. The runner distinguishes an explicit rule refusal from unrelated SQL
errors and captures before/after fixture checksums and probe statuses.
A refusal can roll back the script or leave an earlier committed statement.
It is an observed prevention outcome, not a product PASS or FAIL. The
independent oracle and unmodified reference scripts remain the comparison.

The alternative pg_agent_gate preview extension is not installed by this
control. The S006 plain rule uses stock PostgreSQL; the extension's additional
preview limits remain a separate check. Do not count setup time as write,
seal, start or batch speed. Keep private reports on the supplied host.

This runner has been prepared but has not run a PostgreSQL case locally.
See `not_run.json`.
