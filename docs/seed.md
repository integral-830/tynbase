# Log seed

`tynbase seed build --pg-bin <folder> --dataset <pool/parent/name> --database <name> --tenant <uuid>
--project <uuid> --manifest <file> [--sudo] -- <load command>...`

Use a fresh child of a mounted parent. H1 server setup mounts `tyn/seeds` at `/mnt/tyn-seeds`, so `--dataset tyn/seeds/s002-run1` will mount at `/mnt/tyn-seeds/s002-run1`.

It makes the dataset with `recordsize=16K`, initialises PostgreSQL, runs the load command (which
gets `PGHOST`, `PGPORT`, `PGUSER` and `PGDATABASE`), sets the roles and the publication `tyn_all`,
creates the slot `tyn_ev`, stops the server, takes the snapshot `<dataset>@seed`, makes the dataset
read-only and writes the manifest `tyn-seed/1`. A build that stops early writes no manifest, and
without a manifest nothing is a seed. Exit 2 is a wrong call, exit 4 a build that did not finish.

Digests in the manifest are SHA-256 of:

| Field | Input |
|---|---|
| `catalog_digest` | output of `sql/seed/catalog_state.sql` |
| `role_digest` | output of `sql/seed/role_state.sql` |
| `publication_digest` | output of `sql/seed/publication_state.sql` |
| `config_digest` | bytes of `postgresql.conf`, `pg_hba.conf`, `pg_ident.conf`, in that order |
| `pg_build_digest` | the `postgres` program file |

The build refuses what would let the agent act as someone else or change settings unseen: a
`SECURITY DEFINER` function with a superuser owner or no fixed `search_path`, an untrusted language,
`dblink`, `pg_cron`, a foreign data wrapper, and settings left in `postgresql.auto.conf`. Objects in
`tyn_scratch` are not part of the digests.

The only login in the seed is `tyn_control`, over the local socket with peer authentication.
`tyn_agent` gets `LOGIN` when a branch starts.

## Not yet shown

The stock regression suite, BM-12.b and BM-01.c still need host acceptance runs.
`--sudo` assumes passwordless `sudo` for `zfs` and `chown`. The manifest has a digest and no
signature, while the step card says signed.
