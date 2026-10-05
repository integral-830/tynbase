# Measurement hosts for S000

Two hosts in one zone, both Ubuntu 24.04 amd64 with a private network between them:

- the **measured host** (H1) runs PostgreSQL on its data disk;
- the **load host** runs every client: `ci/run accept`, the checker and the timing harness.

Load therefore always comes from the other host. `ci/run accept` refuses to start unless the server sees the client on a network address other than its own, so a socket or a loopback connection is refused.

## Setup

Clone the tree at the commit under test on both hosts. The two addresses are the private ones.

```sh
# measured host
sudo python3 ci/device.py <by-id name>      # read only, refuses on any doubt
sudo python3 ci/host_setup.py server --disk <by-id name> --listen <measured address> --load <load address>
# load host
sudo python3 ci/host_setup.py load
```

`device.py` needs `zpool`, which the server setup installs before it runs the same check. Before that, a run by hand refuses.

The server setup formats only the named disk, with ext4, and only after the check passes. A disk with a signature is never touched, so it does not repair or repeat a setup. The server accepts network connections from the load address alone, without a password, so no credential is stored. Use it only on a disposable host on a private network.

Copy `target/host-facts.txt` from the measured host to the load host.

## Acceptance run

On the load host, in a clean tree. The run takes about a day, so start it where a lost connection does not end it.

```sh
export PGHOST=<measured address> PGPORT=5432 PGUSER=postgres PGDATABASE=postgres
export PATH="$PWD/target/pins/python/bin:$PATH"
nohup python3 ci/run accept S000 --host H1 --host-facts host-facts.txt > ../accept.log 2>&1 &
```

Keep the facts file and the log outside the tree, or the tree is not clean.

It runs, in this order: 30 loads of 1 GiB, K01 to K20 through the checker, the damaged K02, a server killed during a case, a truncated export, BM-00.a, BM-00.b and the removal of the fixture database. BM-01.c is counted from the case runs. It stops at the first wrong verdict. An open result (`inconclusive`) does not stop it. The killed server and the truncated export use a throwaway server on the load host.

Results are in `tests/results/S000/<attempt>/` and `bench/results/S000/<run id>/`, each folder with `SHA256SUMS`. Copy them off the host and check them with `sha256sum -c SHA256SUMS`. Keep failed attempts. Undo ends by deleting both checkouts, after the copy is checked.

## Dry run

```sh
python3 ci/with_postgres.py python3 ci/run accept S000 --dry-run
```

Small tables and short runs on any server. Output goes to `target/ci/accept/` with a `NOT_EVIDENCE` file. It never returns `match`.

## Known gaps

- **CPU per commit.** The harness reads it from the server's processes on its own machine. From the load host it cannot, so BM-00.a ends `inconclusive` and the acceptance run cannot return `match`.
- **Run time of BM-00.b.** The harness counts a delay run as evidence only with 10 pairs of 5 minutes, about 2 hours. Ten such runs take about 20 hours, not the 30 minutes per run in the budget.
- **Wrong-row runs** write no `not_evidence` list, so their records cannot say that they are not evidence.
- **Measured host facts.** `run.json` records the kernel of the load host. The facts of the measured host are only in the facts file.
- **ZFS and kernel** have no pin in `versions.toml`. No pool is made. `zfsutils-linux` from Ubuntu is installed only to list pools.
