# SQL trigger controls

Install one mode on a separate, loaded seed for the comparison. The seed must use
`wal_level=replica`, have the restricted `tyn_agent` role and have no decoding slot
or publication. The installer refuses seeds containing foreign tables. Run as
the trusted controller before granting the agent LOGIN.
Pass the scratch namespace OID recorded by the seed build, obtained from
`pg_namespace` when the scratch schema is created.

```sh
psql -Xw -v scratch_schema_oid=<recorded-oid> -f sql/controls/key.sql
```

Choose `append.sql` for R2a or `summary.sql` for R2s in a different seed.
All three scripts use the same installer. The generated tables and functions
are owned by the private NOLOGIN `tyn_ledger_owner` role. The controller runs
`catalog.sql` after final seed preparation and stores its result in the seed
evidence. After fencing writers, run `catalog.sql` again from a fresh snapshot
and compare the catalog row versions with the seed. Run `coverage.sql` for both
persisted gaps and the current table and trigger inventory. A missing receipt
or `coverage_ok: false` withholds a complete result. Compare the application
catalog separately. Write protected markers to
`tyn_capture.markers` in controller transactions with the correct attempt,
nonce, generation, host session, server epoch and lineage. The schema includes
the marker and gap tables for all modes.

Each persistent application relation is an explicit entry in
`tyn_capture.relations`, including tables with no agent grant. Partition root
and leaf statement triggers write the same logical-root ledger. The table has
the target and root OIDs, ledger OID and the ordered primary-key attribute
numbers. Scratch exclusion uses the recorded namespace OID. Private capture
objects are excluded by their newly created namespace identity.

- R2 stores one typed key per old or new transition row in the logical
  table's ledger, in columns `k1`, `k2` and so on. Read distinct keys, then
  read seed and sealed table rows using their primary keys.
- R2a stores typed full composite row images, source relation, operation,
  image kind, transaction ID and sequence. The append table has no index.
- R2s uses the typed primary-key columns and a single primary-key index.
  First and last image presence are explicit, independent of SQL NULL.
  Upsert in sorted key order. The table uses fillfactor 50.

A missing primary key, custom/non-default key operator class, different index
collation, or ambiguous traditional inheritance write records an incomplete-coverage
witness when rows change. TRUNCATE records
`truncate_unresolved` for every mode; R2a also records its truncate event and a
root R2s truncate marks known last images absent. A partition truncate with
unresolved membership cannot certify a result. Do not treat a gap as an empty
result. Catalog validation and marker-chain validation are required before a
ledger can certify a report. R2a and R2s are comparison methods whose stored
values can differ from the sealed table with nested customer triggers. Only R2
is a product candidate.

On a disposable loaded branch, run `psql -Xw -f sql/controls/check.sql` as the
controller to check that one no-op update made as the agent produces only its
expected ledger rows and no recursive capture. It rolls back the changes.
The host evidence still needs the full K-case controls, permission and
catalog-version tests, partition/cascade and truncate cases, and timing.
