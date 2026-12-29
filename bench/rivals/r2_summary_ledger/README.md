# R2s first/last summary

Use the shared setup and host conditions described in
[the key-ledger runbook](../r2_trigger_ledger/README.md), selecting
`sql/controls/summary.sql` for a fresh seed. The summary table has the typed
primary-key index only and fillfactor 50, with explicit first/last presence.
It reads the summary using one controller connection and needs no seed lookup.

Run `python3 -B bench/rivals/r2_summary_ledger/read.py` with the same marker,
catalog, sealed service and output arguments as R2, omitting `--seed-service`.
The reader preserves the stored images, including any incorrect first/last
values caused by nested triggers. This mode is a timed rival, not a product
candidate. See `rival.json` for its tuning record.

Known limit: a statement that changes one row more than once is refused with
21000 (`ON CONFLICT DO UPDATE` cannot affect a row a second time) and rolled
back. It was seen in N21-double_set_null, where two `ON DELETE SET NULL` keys
update the same row in one statement. The log, key and append forms record it.
