# R5 trusted row branches

Reviewed upstream [pg_rowbranch 0.1.2 release and README](https://pgxn.org/dist/pg_rowbranch/).
It requires PostgreSQL 18 and a preloaded extension at server startup. Its row
branching is available on explicitly enabled keyed ordinary tables. Partitions,
traditional inheritance, temporary and typed tables are among the excluded
shapes. The branches share one instance, and the native diff is a row-level
comparison, so it does not by itself certify every committed key.

The existing K01–K05 scripts use an ordinary keyed orders table and basic
INSERT, UPDATE, DELETE and transaction boundaries. They fit the documented
surface for a trusted-script test. The adapter does not use merge, conflict
resolution, partitioning, an agent's arbitrary SQL or the TynBase capture
functions.

Use a supplied, disposable PostgreSQL 18.7 host with the exact pg_rowbranch
0.1.2 package already verified and preloaded. Record the artifact digest and
installed extension SQL version separately. Creating the extension and
restarting the instance are host preparation, outside this script. Upstream
source installation would require a reviewed source archive, PostgreSQL 18
server headers and PGXS. No such installation or download has been performed.

Load a fresh S000 orders fixture in a database named `tyn_r5_<unique suffix>`
and configure a local controller libpq service. The adapter enables
only orders, creates a branch from main, executes the selected trusted K
script on that branch and records its native diff along with branch and main
table checksums. It never merges; discard the disposable database afterwards.

```sh
python3 -B bench/rivals/pg_rowbranch/run.py k01 --service disposable_r5 \
  --package-sha256 VERIFIED_SOURCE_DIGEST --output k01.json
```

Replace the digest with the verified package SHA-256, not a guessed value.
Repeat for k02–k05 with a fresh fixture per case. Compare observed facts with
the independent oracle. In particular, final rows and native diff must not
be substituted for a complete write history when a key was restored or a
change rolled back. Record setup time and observations only; no performance
claim from this control.

The extension is not installed or run in this preparation. See
`not_run.json`.
