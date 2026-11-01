# R2 typed key ledger

The mode uses the SQL controls in `sql/controls/key.sql` and the same
PostgreSQL/ZFS clone, admission, version, durability, memory and disk settings as
the other measured methods. Use `wal_level=replica`, without a logical slot or
publication, and keep the capture-off baseline on that same setting. Preserve
all other measured-host settings. The workload driver must reuse its P1/P1D
sessions in the same paired schedule for each method. The per-mode tuning
record is `rival.json`.

## Prepare the seed

Use a fresh loaded seed, restricted roles, and recorded scratch namespace OID.
Run the matching installer (as the trusted controller) and save the final
catalog receipt before publishing the seed.

```sh
psql -Xqw -v scratch_schema_oid=RECORDED_OID -f sql/controls/key.sql
psql -XqAtw -f sql/controls/catalog.sql > catalog.json
```

Replace `RECORDED_OID` with the actual OID recorded by the seed build. For the
other two modes use `append.sql` or `summary.sql`. Capture-off uses its own
seed without any capture objects. A trigger seed must be prepared separately
from the log seed. The ordinary seed/cell CLI still needs its trigger-mode
integration before it can drive all these rivals.

## Seal read

The caller must have created the separate clones, written a committed protected
OPEN before allowing the script, and fenced all application writers and
disabled agent login before a synchronous controller SEAL. Record the actual
host boot ID, ZFS load GUID, attempt ID, generation and private marker nonce.
Use configured libpq service aliases for the private controller connections,
one to the sealed clone, and one to a fresh, untouched scratch clone of its
exact seed. The reader checks that both have the same system identifier,
catalog and mode, distinct data directories, and empty seed ledger/markers.
It never starts a database.

```sh
python3 -B bench/rivals/r2_trigger_ledger/read.py \
  --sealed-service sealed --seed-service seed --catalog catalog.json \
  --attempt ATTEMPT_UUID --generation 1 --nonce-file private_nonce.bin \
  --boot-id BOOT_UUID --pool-load-guid LOAD_GUID --output facts.json
```

The nonce file holds exactly 32 raw bytes. Supply actual attempt/host values
and use a fresh output pathname. The caller must bind the service aliases to
the exact attempt and seed, independently verify the host session and keep
the fence in effect. Capture schema and ledger privilege checks, observed
coverage gaps, catalog row versions and the exact first and last marker
bindings are checked. The reader refuses warnings, missing evidence and
malformed rows.

The distinct typed keys are read from the sealed clone. Primary-key equality
and strict canonical-text key equality select their final rows; batches of
1,000 keys select initial rows from the scratch seed. One controller connection
per clone is reused across tables and batches. No per-key connection or query
is needed. The reader preserves explicit absent rows and SQL NULL, uses
fixed PostgreSQL text-output settings, and emits the reducer's relation OIDs,
type-tagged length-first encoded keys and before/after row values. The
`differences`, `touched` and `unchanged_touched` views use strict equality.
The same on-disk facts format is used for R2a and R2s.

The private JSON file is synced and installed without overwriting other
results. Stdout reports capture status, the time spent in the reader
(`reader_to_file_ns`), and the monotonic timestamp after the file and
directory are synced (`report_fsynced_monotonic_ns`). For BM-03, the driver
records `seal_request_monotonic_ns` before asking the controller to fence
and seal. Use that start and the reader's sync timestamp on the same host
and monotonic clock. Run independent oracle verification after the timer
ends. Missing or invalid reports are censored, and only an oracle-verified
capture can count. Do not publish raw rows or the nonce.

Test the pure reader logic locally with
`python3 -B bench/rivals/r2_trigger_ledger/test_reader.py`. The actual SQL
installation, comparable local clones, K and bypass/fault drills, and P1/P1D
paired timings must run in a supplied host window. The three ledgers have no
measured performance or correctness verdict at preparation time.
