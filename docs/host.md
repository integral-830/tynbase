# Measurement hosts for S000

Two hosts in one zone, both Ubuntu 24.04 amd64 with a private network between them:

- the **measured host** (H1) runs PostgreSQL on a ZFS pool on its data disk;
- the **load host** runs every client: `ci/run accept`, the checker and the timing harness.

Load therefore always comes from the other host. `ci/run accept` refuses to start unless the server sees the client on a network address other than its own, so a socket or a loopback connection is refused.

## Setup

Clone the tree at the commit under test on both hosts. The two addresses are the private ones.

```sh
# measured host
sudo python3 ci/host_setup.py kernel        # pinned kernel, made the boot default
sudo reboot                                 # a reboot keeps the local disk, a stop erases it
sudo python3 ci/host_setup.py server --disk <by-id name> --listen <measured address> --load <load address>
# load host
sudo python3 ci/host_setup.py load
```

The server setup builds the pinned OpenZFS from source, checks the disk with `ci/device.py` and only then creates the pool `tyn` on it. A disk with a signature is never touched, so the setup does not repair or repeat itself. `ci/device.py` only reads and can be run again by hand.

If the server setup fails after the pool was made, or the measured host is rebooted after it, end both runs, terminate the host and start a new one. Nothing imports the pool or starts the server again.

| Setting | Value |
|---|---|
| Pool | `autotrim=off`, `ashift` as detected |
| Dataset `tyn/stock` | `recordsize=16K`, `compression=lz4`, `direct=disabled`, `sync=standard` |
| ZFS module | `zfs_bclone_enabled=0`, cache limit 64 GiB |
| PostgreSQL | stock settings, `max_prepared_transactions=4` |

`recordsize` and `compression` follow the seed datasets, so that later comparisons differ in the method and not in the disk settings.

## Logins

The server listens on the private address only. Every login needs a password, with one exception: the two case roles `tyn_writer` and `tyn_other`, which may only read and write the test table, from the load host, into databases named `tyn_oracle_*`.

The password is made during setup and kept in `/etc/tyn/pgpassword`, readable by root only. Pass it to the load host without showing it, from the operator's machine:

```sh
ssh <measured> sudo cat /etc/tyn/pgpassword | ssh <load> 'umask 077; cat > ~/.tyn-pgpassword'
```

The connection is not encrypted. Use it only between two disposable hosts on a private network, with synthetic data.

Copy `target/host-facts.txt` from the measured host to the load host.

## Acceptance run

On the load host, in a clean tree. Start it where a lost connection does not end it.

```sh
export PGHOST=<measured address> PGPORT=5432 PGUSER=postgres PGDATABASE=postgres
export PGPASSWORD="$(cat ~/.tyn-pgpassword)"
export PATH="$PWD/target/pins/python/bin:$PATH"
nohup python3 ci/run accept S000 --host H1 --host-facts ../host-facts.txt > ../accept.log 2>&1 &
```

Keep the facts file and the log outside the tree, or the tree is not clean. The run refuses another kernel or ZFS version, any other login without a password, and a case role with rights on the server.

It runs, in this order: 30 loads of 1 GiB, the write audit of every case script, K01 to K20 through the checker, the damaged K02, a server killed during a case, a truncated export, BM-00.a, BM-00.b and the removal of the fixture database. BM-01.c is counted from the case runs. It stops at the first wrong verdict. An open result (`inconclusive`) does not stop it. The killed server and the truncated export use a throwaway server on the load host.

Results are in `tests/results/S000/<attempt>/` and `bench/results/S000/<run id>/`, each folder with `SHA256SUMS`. Copy them off the host and check them with `sha256sum -c SHA256SUMS`. Keep failed attempts. Undo ends by deleting both checkouts, after the copy is checked.

## Reduced host, correctness only

For a measured host smaller than H1, with a data disk of at least 900 GB. It runs the loads, every case, the fault checks and the ten injected wrong rows. It does **not** run BM-00.a or the injected delay of BM-00.b: those stay owed on H1, and so does every speed claim. Add `--reduced` to the `server` command, then run with `--host H1-reduced`:

```sh
python3 ci/run accept S000 --host H1-reduced --host-facts ../host-facts.txt
```

`accept.json` and the last line of the run name `H1-reduced`, `correctness-only` and what was not measured. A `match` there is about correctness only. The other result files do not repeat this, so keep them together with `accept.json`. A run that claims `H1` refuses a host set up this way.

## Rehearsal on small hosts

It tries the setup and the whole run on real machines and measures nothing. Any two small amd64 machines on a private network will do, and any spare disk of 10 GB or more. Set up as above, adding `--rehearsal` to the `server` command. A host set up that way is marked and a real run refuses it. Then on the load host, after the three `export` lines of the acceptance run:

```sh
python3 ci/run accept S000 --dry-run --host-facts ../host-facts.txt
```

It ends `inconclusive`, never `match`. In `accept.json`, `would_refuse` lists what a real run would stop on. On correct small hosts it holds two entries: the host name and the rehearsal mark.

## Dry run

```sh
python3 ci/with_postgres.py python3 ci/run accept S000 --dry-run
```

Small tables and short runs on any server. Output goes to `target/ci/accept/` with a `NOT_EVIDENCE` file. It never returns `match`.

## Not yet tried on real hosts

`ci/host_setup.py` has only run against fake commands. The kernel install and boot order, the ZFS build against that kernel, the pool creation and the connection between two hosts are first tried in the window.
