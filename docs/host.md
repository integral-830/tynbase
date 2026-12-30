# Measurement hosts for S000–S002

Two hosts in one zone, both Ubuntu 24.04 amd64 with a private network between them:

- the **measured host** (H1) runs PostgreSQL on a ZFS pool on its data disk;
- the **load host** has at least four vCPUs for S001 and runs `ci/run accept`, the checker and the timing harness.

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

### ZFS transaction group tuning

When a sustained write rate has been measured for the selected data disk, pass it to `server` as `--disk-write-bytes-per-second <bytes-per-second>`. Setup sets `zfs_dirty_data_max` to half that rate, rounded down to whole bytes. For example, `--disk-write-bytes-per-second 600000000` sets `zfs_dirty_data_max=300000000`. Supply a measurement from an approved host run. Omitting the option leaves the ZFS default in effect.

Use `--zfs-txg-timeout <seconds>` to override the transaction group timeout for a profiling window. Omitting it leaves the ZFS timeout default in effect. Setup records the live dirty-data limit and timeout in the measured host's `target/host-facts.txt`, along with the write rate when supplied. If the loaded module differs from a requested value, setup refuses before creating the pool.

### CPU idle latency

Both `server` and `load` enable `tyn-cpu-latency.service`. The service writes a zero-microsecond request to `/dev/cpu_dma_latency` and keeps the device open while it runs. Setup verifies the effective value and records `cpu_dma_latency_us=0` in each host's `target/host-facts.txt`. The service enables read access so the acceptance process and the measured PostgreSQL backend can verify the kernel value. [Linux CPU latency QoS documentation](https://docs.kernel.org/power/pm_qos_interface.html)

For a timing run on H1 or H1-S, acceptance reads the effective value live on both hosts. A missing or nonzero value refuses the run. Keep the holder active for the whole run. To inspect either host, use `systemctl is-active tyn-cpu-latency.service` and `od -An -v -t x1 -N4 /dev/cpu_dma_latency`. The request produces four `00` bytes.

### Measured PostgreSQL services

The measured host needs cgroup v2. `server` installs and starts `tyn-pg-5432.service` for `/mnt/tyn/pg`. `beside` starts `tyn-pg-5433.service` for `/mnt/tyn/pg2` after the first service is active. Each service accounts for the postmaster and every worker in its own cgroup. The services start only on request and require `/mnt/tyn` to be mounted.

For each configured port, check `systemctl show -p ActiveState -p MainPID -p ControlGroup tyn-pg-5432.service` (use `tyn-pg-5433.service` for 5433). Require an active service and a nonzero main PID. Confirm the main process's `/proc/<MainPID>/cgroup` and the backend's `SELECT pg_read_file('/proc/self/cgroup');` from the load host report the same cgroup v2 path. It must end in the matching unit name, and its directory under `/sys/fs/cgroup` must contain `cpu.stat` with `usage_usec`. Save the checks with the host facts before measuring.

Manage an installed cluster with `sudo systemctl restart tyn-pg-5432.service` or the corresponding 5433 unit. Restart only between attempts and repeat the readiness and cgroup checks. Logs are in `/mnt/tyn/pg/server.log` and `/mnt/tyn/pg2/server.log`. On hosts set up with the older direct `pg_ctl` start, use a fresh host setup for the service-based runs.

If the server setup fails after the pool was made, or the measured host is rebooted after it, end both runs, terminate the host and start a new one. Nothing imports the pool or starts the server again.

| Setting | Value |
|---|---|
| Pool | `autotrim=off`, `ashift` as detected |
| Dataset `tyn/stock` | `recordsize=16K`, `compression=lz4`, `direct=disabled`, `sync=standard` |
| ZFS module | `zfs_bclone_enabled=0`, cache limit 64 GiB, or half the memory of a smaller host |
| PostgreSQL | stock settings, `max_prepared_transactions=4` |

`--tuned`, on `server` and `beside`, sets up a stock server with the settings below for a measurement. It is not the default, and no plan text prescribes these values. `fsync`, `synchronous_commit`, data checksums and `full_page_writes` stay as they are. The values go to `target/host-facts.txt`. A/A sides run against the same server, and side by side both servers need `--tuned`. A `beside` without it on a tuned host gets `huge_pages=off`, so the reserved pages stay with the tuned server.

| Setting | Value | Reason |
|---|---|---|
| `shared_buffers`, `huge_pages` | `2GB`, `on` | The 1 GiB table and its index stay in memory. `on` fails loudly when pages are short |
| `max_wal_size`, `checkpoint_timeout` | `16GB`, `1h` | A 5 minute side writes about 2 GB of log. Only the checkpoints the harness forces should start |
| `wal_init_zero`, `wal_recycle` | `off`, `off` | The PostgreSQL manual names copy-on-write file systems. The seed builder sets both |
| Dataset `tyn/wal` | `recordsize=32K`, `compression=lz4`, `direct=disabled` | OpenZFS advises separate data and log datasets. Same pool and disk, so a small effect at most |

`recordsize` and `compression` follow the seed datasets, so that later comparisons differ in the method and not in the disk settings.

## Logins

The server listens on the private address only. Every login needs a password, with one exception: the two case roles `tyn_writer` and `tyn_other`, which may only read and write the test table, from the load host, into databases named `tyn_oracle_*`.

Allow inbound private TCP 5432 from the load host security group. For S001 also allow private TCP 5433 from the same group. Keep both database ports closed to public traffic.

The password is made during setup and kept in `/etc/tyn/pgpassword`, readable by root only. Pass it to the load host without showing it, from the operator's machine:

```sh
ssh <measured> sudo cat /etc/tyn/pgpassword | ssh <load> 'umask 077; cat > ~/.tyn-pgpassword'
```

The connection is not encrypted. Use it only between two disposable hosts on a private network, with synthetic data.

Copy `target/host-facts.txt` from the measured host to `../host-facts.txt` on the load host. Keep the load host's separate `target/host-facts.txt` with the result.

## Acceptance run

On the load host, in a clean tree. Start it where a lost connection does not end it.

```sh
export PGHOST=<measured address> PGPORT=5432 PGUSER=postgres PGDATABASE=postgres
export PGPASSWORD="$(cat ~/.tyn-pgpassword)"
export PATH="$PWD/target/pins/python/bin:$PATH"
nohup python3 ci/run accept S000 --host H1 --host-facts ../host-facts.txt > ../accept.log 2>&1 &
echo "$!" > ../accept.pid
```

Keep the facts file and the log outside the tree, or the tree is not clean. The run refuses another kernel or ZFS version, any other login without a password, and a case role with rights on the server.

To stop an active run, send `kill -TERM "$(cat ../accept.pid)"`. The recorded PID runs the acceptance script and its handler publishes the unfinished result.

It runs, in this order: 30 loads of 1 GiB, the write audit of every case script, K01 to K20 through the checker, the damaged K02, a server killed during a case, a truncated export, BM-00.a, BM-00.b and the removal of the fixture database. BM-01.c is counted from the case runs. It stops at the first wrong verdict. An open result (`inconclusive`) does not stop it. The killed server and the truncated export use a throwaway server on the load host.

Results are in `tests/results/S000/<attempt>/`, `bench/results/S000/<run id>/` and, for the paired runs with their run records, `bench/results/S001/<run id>/`, each folder with `SHA256SUMS`. Copy them off the host and check them with `sha256sum -c SHA256SUMS`. Keep failed attempts. Undo ends by deleting both checkouts, after the copy is checked.

### S000 checks outside the runner

1. **Noisy host.** In a separate run during observed contention, load a fresh full fixture into a separate scratch database and run full BM-00.a with profile P0 and 10 A/A pairs from the load host. Record host load during each pair and keep the harness `run.json` and raw samples at the returned run path. Save the host observations, run ID and verdict in `tests/results/S000/<attempt>/noisy-host/`. Verify `inconclusive` when the noise leaves the result unresolved. Keep this run separate from acceptance calibration and record the check as pending if you cannot observe the losing case.
2. **End-to-end K01.** On the isolated H1 pair use a fresh scratch database. Start a monotonic timer before `python3 fixtures/orders/generate.py --full --database tyn_s000_e2e`. Check the loaded row count and checksum, then execute `psql -X -v ON_ERROR_STOP=1 -d tyn_s000_e2e -f fixtures/kcases/k01.sql` and record its successful single-row update. From a new session verify order 7 is 1 and that the full table still has the original count and checksum when you read order 7 with its original status 0 in the fixture's `CHECKSUM` query. Compare those facts with `fixtures/kcases/k01.json`, print the verdict, then stop the timer. Use the same database throughout. Save the commands, fixture parameters, observations, observed verdict and elapsed time in `tests/results/S000/<attempt>/end-to-end/`, then drop the scratch database.

Use a fresh attempt directory for these manual checks and include the build SHA, host facts, configuration, run references and `SHA256SUMS` in the exported evidence.

## Reduced host, correctness only

For a measured host smaller than H1, with a data disk of at least 900 GB. It runs the loads, every case, the fault checks and the ten injected wrong rows. It does **not** run BM-00.a or the injected delay of BM-00.b: those stay owed on H1, and so does every speed claim. Add `--reduced` to the `server` command, then run with `--host H1-reduced`:

```sh
python3 ci/run accept S000 --host H1-reduced --host-facts ../host-facts.txt
```

`accept.json` and the last line of the run name `H1-reduced`, `correctness-only` and what was not measured. A `match` there is about correctness only. The other result files do not repeat this, so keep them together with `accept.json`. A run that claims `H1` refuses a host set up this way.

## Small measured host, H1-S

The same `--reduced` setup, run with `--host H1-S` for S000 and S001. It runs everything, the timing checks included, and every result names `H1-S`. Use it where the workload fits 4 vCPU, 32 GiB and one disk of at least 900 GB, with a 4 vCPU load host. The measured host facts must report at least 4 vCPU and 30 GiB of Linux-visible RAM to allow for reserved memory.

```sh
python3 ci/run accept S000 --host H1-S --host-facts ../host-facts.txt
```

A correctness result is final, and so is a met limit. A missed timing limit is `inconclusive`, never `mismatch`, and is repeated on H1. Nothing measured here counts as measured on H1.

## Small measured host, H1-8

As H1-S, run with `--host H1-8`, for a measured host with 8 vCPU and 64 GiB and one data disk of at least 900 GB. The host facts must report at least 8 vCPU and 60 GiB of Linux-visible RAM. Every result names `H1-8`, and the same rule applies: ratios on one host are final, a missed absolute limit is `inconclusive`.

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

## S001: run records and noise

Same hosts, setup, `export` lines and clean tree as the acceptance run above, after S000 is accepted. First add the second server on the measured host, on the same dataset, port 5433 and the same password:

```sh
# measured host
sudo python3 ci/host_setup.py beside --listen <measured address> --load <load address>
# load host
pg_isready -q -t 5 -h "$PGHOST" -p 5432
pg_isready -q -t 5 -h "$PGHOST" -p 5433
```

Start acceptance only after both probes succeed from the load host on the measured host's private address.

```sh
nohup python3 ci/run accept S001 --host H1 --host-facts ../host-facts.txt > ../accept-s001.log 2>&1 &
echo "$!" > ../accept-s001.pid
```

It runs, in this order: one load of 1 GiB, K01 to K20 through the checker (BM-01.c), three groups of 10 A/A pairs, 30 side-by-side pairs, BM-00.b, one paired run that is killed on purpose, the check of the record writing time and the removal of the fixture databases.

- Each group, and all 30 pairs together, must show `no difference`. If only a 1% half-width is missed, a note says that later tests start with 30 pairs. A missed 3% on p99 leaves the step open and S002 waits, also when the 30 pairs together reach it.
- Side by side, `tynbase-bench run BM-00 ... --beside 5433` loads both servers at once. In an `AB` pair side A runs on the first server, in a `BA` pair on the second. The script gives each server half of the physical cores with `taskset`, and frees them afterwards. A run without separate cores is no evidence. Only mean commit time and CPU per commit are read from it; `calibration.json` says for each whether it was steadier. The load host runs two spinning writers then, so give it at least four CPUs.
- `tynbase-bench compare a1 b1 a2 b2 a3 b3` judges several sessions of one configuration as one set of pairs. A record of a detection run with under 100,000 commits can show a difference, never `no_difference`.
- Writing the run record must add under 1 ms per run. The digest of the raw samples is timed apart and not counted.
- The killed run terminates the load-side harness process group. Both measured services stay up. This run is one beyond those judged. It is never replaced and is listed under `runs`.

After S001 passes on H1, freeze `RB-0` once under `bench/baselines/rb-0/` with two reviewer approvals. Record the exact build, stock PostgreSQL 18.7 settings and filesystem, host facts and noise limits, fixture and configuration digests, run IDs, `accept.json`, `calibration.json` and checksummed references to the raw samples. Keep the accepted evidence available and retain the frozen record as the reference for later comparisons.

Results are in `tests/results/S001/<attempt>/` and `bench/results/S001/<run id>/`; the wrong-row runs stay in `bench/results/S000/`. `accept.json` lists every timed run under `runs`, and `calibration.json` holds the intervals. Never delete a run folder.

`--dry-run` in place of `--host H1` works as for S000. S001 has no reduced mode: `--host H1-reduced` is refused.

### S001 correctness alone

The interrupted run, the K cases, the wrong-row runs and the undo need only one PostgreSQL server of the pinned version, on any Linux, as an ordinary user, with no load host:

    ci/with_postgres.py ci/run accept S001 --postgres

The result names the host `postgres`. Its `correctness` verdict covers these checks, its `timing` verdict is `not measured`, and its status is never `match`. The undo reruns K01 and K02 with the checker of the S000 build, which `git worktree` takes from this repository.

## S002: seed datasets

The pool root has `mountpoint=none`. The `server` setup mounts `tyn/seeds` at `/mnt/tyn-seeds` (`compression=lz4`, `direct=disabled`). It also mounts `tyn/workers` at `/mnt/tyn-workers` for branch clones (`recordsize=16K`, `compression=lz4`, `direct=disabled`, `sync=disabled`, `atime=off`). Pass a fresh child such as `tyn/seeds/s002-run1` to the [seed builder](seed.md) as `--dataset`.

```sh
sudo zfs list -H -o mountpoint,mounted tyn/seeds
```

Confirm `/mnt/tyn-seeds` and `yes` before building. The builder checks the child has an absolute mounted directory before changing ownership or running `initdb`.

### BM-12.b seed preparation

On the measured host, use the non-root operator with delegated ZFS access. Prepare the Cargo cache with the pinned toolchain and `cargo fetch --locked`. The runner builds a fresh release binary offline from the clean measurement checkout and records its digest, toolchain and live host versions. Run with the pinned Python and host facts from setup.

```sh
target/pins/python/bin/python3 ci/run accept S002 --host H1-S \
  --host-facts target/host-facts.txt
```

The runner first interrupts a scratch build after slot creation and checks that it publishes no manifest or snapshot. It then builds five fresh seeds. It verifies the full fixture, time from completed load to confirmed fast shutdown, 16 KiB table blocks and the read-only snapshot, and records the whole-build time separately. It checks for dependent clones before destroying the snapshot and destroys only its exact scratch dataset after the server is down. The samples, fixture checksums, manifests and host facts go to `bench/results/S002/<run-id>/`. The report gives the observed fixed limit comparison and leaves acceptance open for the baseline and the remaining S002 checks.

### S002 correctness alone

```sh
ci/run accept S002 --postgres --pg-regress-build <built PostgreSQL 18.7 source>
python3 ci/run accept S002 --correctness-only --host-facts target/host-facts.txt --pg-regress-build <built source>
```

The first needs no ZFS: the seed builder on a plain folder, the stock suite, K01 by the stock checker and K01/K02
of the previous build. The second runs on any host with a ZFS dataset, adds one interrupted and one complete
build with the scratch copy checks, and records no time. Both end at best `inconclusive`: the relative baseline
needs a measured host.

### Seed signing keys

Every seed manifest is signed, and nothing reads a manifest without checking it. On the host that builds and
reads seeds, outside any Git work tree:

```sh
umask 077 && openssl rand -hex 32 > ~/seed-signing.key
export TYN_SEED_SIGNING_KEY=$HOME/seed-signing.key
tynbase seed public-key > ~/seed-trusted-keys
export TYN_SEED_TRUSTED_KEYS=$HOME/seed-trusted-keys
```

`seed build` needs the first variable. Every command that reads a manifest needs the second, so set it for
commands that arrive over SSH as well. To rotate, add the new public key, rebuild the seeds, remove the old one.
The key file never goes into an evidence copy.

## S004 drills

`ci/run accept S004` takes `--host H1|H1-S --host-facts F`, `--correctness-only` (any ZFS host, no timing; an optional `--host-facts F` records that file, so that S006 gates can use the result) or `--postgres` (only PostgreSQL, no seed). The drills use the signed seeds `s006-key`, `s006-append`, `s006-summary`, `s006-off` and, for the wide-row read, `s004-wide` (1,000,000 rows with 2 KiB of `pad`). `--previous-sha` names the earlier build for the reruns. A part without its seed, build or judge stays pending. The trigger controls also stay pending until seed build writes a seed record.

## S003 branch checks and BM-04.a

Use the same clean revision on both hosts. On the measured host, place the verified S002 manifest at `seeds/<id>.json`, keep the mounted `tyn/workers` parent, and prepare the Cargo cache as for S002. On the load host, keep the stock PostgreSQL connection settings used for S000 and an SSH alias for the measured operator with its host key already verified.

```sh
target/pins/python/bin/python3 ci/run accept S003 --host H1-S --host-facts ../host-facts.txt \
  --measured <ssh-alias> --remote-root <absolute-checkout> \
  --seed <id> --database tyn_orders
```

Two other modes record no time and judge none. `--correctness-only` takes the same options without `--host`, on any ZFS host with the pinned versions and dataset settings. `--postgres` needs no other option and no ZFS: it runs the stock checker and the K01, K02, K15 and all-case rerun on the S002 build, on new servers of its own. Correctness stays pending there.

A full run also starts three branches that expect another slot position, identifier or role digest and requires each refusal, reruns the S002 build after undo (the load host needs the pinned PostgreSQL programs under `--pg-bin`), and times copies of a smallest template database on the measured host against the branch starts.

The load host reruns the stock K01–K20 checker, verifies K01's final rows in a fresh agent session, checks the seed checksum across 100 cycles and runs an isolated backend-crash drill. Branch verdicts K01–K20 and the test-build restart and killed-cell drills remain pending. The start run makes 200 fresh submissions and times each one to the flushed ready event at the load host. A sample needs a unique attempt ID, a successful exit and every timing phase. The absolute timing observation is recorded while the benchmark verdict remains inconclusive pending the relative comparison. Correctness results, including incomplete attempts and their cleanup observations, go to `tests/results/S003/<run-id>/`. Benchmark results go to `bench/results/S003/<run-id>/`. Check both `SHA256SUMS` files on export. Private per-attempt diagnostics remain on the measured host. A timed-out submission cancels the remote process group and retains any recovery records.

## Not yet tried on real hosts

The earlier setup ran on two small AWS hosts and exercised the kernel install, ZFS build, pool, logins and S000 dry run. The new service setup and restart, `ci/host_setup.py beside`, CPU pinning and full H1 acceptance still need a host run.
