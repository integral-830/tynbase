# R2a append ledger

Use the shared setup and host conditions described in
[the key-ledger runbook](../r2_trigger_ledger/README.md), selecting
`sql/controls/append.sql` for a fresh seed. This ledger has no index. It stores
typed old and new images with a sequence and uses one controller connection
to read them in sequence order. No seed lookup is needed.

Run `python3 -B bench/rivals/r2_append_ledger/read.py` with the same marker,
catalog, sealed service and output arguments as R2, omitting `--seed-service`.
The reader derives first/last images from the stored events, even when nested
customer triggers recorded incorrect order. The independent oracle determines
whether its facts are correct. This mode is a timed rival, not a product
candidate. See `rival.json` for its tuning record.
