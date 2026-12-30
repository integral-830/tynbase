#!/usr/bin/env python3
"""Run BM-12.b against fresh measured-host ZFS datasets."""

import argparse
import errno
import hashlib
import importlib.util
import json
import os
import platform
import re
import secrets
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import tomllib
import uuid
from pathlib import Path

from accept import (EXIT, REDUCED_MARK, REHEARSAL_MARK, ROOT, SMALL_HOSTS, Stop, previous_build, seal, small_host_size,
                    stock_case, verdicts)
from accept_baseline import compare
from device import MIN_BYTES, REDUCED_BYTES
from host_setup import arc_bytes

HERE = Path(__file__).resolve()
PARENT = "tyn/seeds"
MOUNT = Path("/mnt/tyn-seeds")
LIMIT_NS = 60_000_000_000
BUILDS = 5
DATABASE = "tyn_bm12b"


def invoke(*command):
    done = subprocess.run(command, cwd=ROOT, text=True, capture_output=True, stdin=subprocess.DEVNULL,
                          env={**os.environ, "LC_ALL": "C"})
    if done.returncode:
        raise RuntimeError(f"{Path(command[0]).name} exited {done.returncode}")
    return done.stdout


def write(path, data):
    path.write_text(json.dumps(data, indent=1) + "\n", encoding="utf-8")


def clean_head(seed_path=None):
    changes = invoke("git", "status", "--porcelain", "--untracked-files=all", "--", ".",
                     ":(exclude)bench/results", ":(exclude)tests/results").splitlines()
    seed_files = () if seed_path is None else (f"?? {seed_path}", f"?? {seed_path}.sig")
    if any(change not in seed_files for change in changes):
        raise ValueError("the measurement checkout must be clean")
    return invoke("git", "rev-parse", "HEAD").strip()


def measured_versions(pg_bin, host):
    """The pins and dataset settings always. The host sizes only for a run that names H1 or H1-S."""
    pins = tomllib.loads((ROOT / "versions.toml").read_text())
    versions = {"kernel": platform.release(), "python": platform.python_version(),
                "zfs": Path("/sys/module/zfs/version").read_text().strip().split("-", 1)[0],
                "postgresql": invoke(Path(pg_bin) / "postgres", "--version").split()[2]}
    expected = {name: pins[name]["version"] for name in ("python", "zfs", "postgresql")}
    if versions != {**expected, "kernel": pins["kernel"]["release"]}:
        raise ValueError("the measured host must use the pinned kernel, ZFS, Python and PostgreSQL")
    if host in SMALL_HOSTS and not small_host_size(invoke("lscpu") + "\n" + invoke("free", "-b"), host):
        raise ValueError(f"the live {host} host needs at least {SMALL_HOSTS[host][0]} vCPU and {SMALL_HOSTS[host][1]} GiB visible RAM")
    devices = re.findall(r"^\s+(/dev/\S+)\s+ONLINE\s", invoke("sudo", "-n", "zpool", "status", "-LP", "tyn"), re.M)
    if len(devices) != 1:
        raise ValueError("the tyn pool needs one online data disk")
    disk_bytes = int(invoke("lsblk", "-bndo", "SIZE", "-s", devices[0]).splitlines()[-1])
    arc = int(Path("/sys/module/zfs/parameters/zfs_arc_max").read_text())
    if (host and disk_bytes < (REDUCED_BYTES if host in SMALL_HOSTS else MIN_BYTES)) or arc != arc_bytes():
        raise ValueError("the measured disk or live ZFS cache limit disagrees with host setup")
    return {**versions, "disk_bytes": disk_bytes, "arc_max_bytes": arc,
            "versions_sha256": hashlib.sha256((ROOT / "versions.toml").read_bytes()).hexdigest()}


def release_build(directory, sha, seed_path=None, features=()):
    if clean_head(seed_path) != sha:
        raise ValueError("the measured revision changed before build")
    version = tomllib.loads((ROOT / "versions.toml").read_text())["rust"]["version"]
    tool = ("rustup", "run", version)
    rust = invoke(*tool, "rustc", "--version").strip()
    if not rust.startswith(f"rustc {version} "):
        raise ValueError("the measured build must use pinned Rust")
    cargo = invoke(*tool, "cargo", "--version").strip()
    binary = directory / "tynbase"
    with tempfile.TemporaryDirectory(prefix="cargo-", dir=directory) as target:
        env = {k: v for k, v in os.environ.items() if not k.startswith(("RUSTC", "CARGO_BUILD_", "CARGO_PROFILE_"))
               and k not in ("RUSTFLAGS", "CARGO_ENCODED_RUSTFLAGS")}
        process = subprocess.Popen([*tool, "cargo", "build", "--release", "--locked", "--offline",
                                   "--bin", "tynbase", *(["--features", ",".join(features)] if features else []), "--target-dir", target], cwd=ROOT, env=env,
                                   stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                                   start_new_session=True)
        try:
            process.wait(timeout=600)
        finally:
            stop_group(process)
        if process.returncode:
            raise RuntimeError("pinned release build failed; prepare the measured checkout's Cargo cache")
        (Path(target) / "release" / "tynbase").replace(binary)
    if clean_head(seed_path) != sha:
        raise ValueError("the measured revision changed during build")
    return {"sha": sha, "profile": "release", "rust": rust, "cargo": cargo,
            "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
            **({"features": list(features)} if features else {}),
            "cargo_lock_sha256": hashlib.sha256((ROOT / "Cargo.lock").read_bytes()).hexdigest()}


def stop_group(process):
    if process.returncode is not None:
        return
    # Keep the child unreaped until after the final signal so its group ID cannot be reused.
    for sig in (signal.SIGTERM, signal.SIGKILL):
        try:
            os.killpg(process.pid, sig)
        except ProcessLookupError:
            break
        except PermissionError:
            if process.poll() is None:
                raise
            break
        if sig == signal.SIGTERM:
            time.sleep(1)
    process.wait()


def dataset_properties(dataset):
    names = ("recordsize", "readonly", "mounted", "mountpoint", "compression", "direct", "sync", "atime",
             "quota", "referenced", "origin")
    values = invoke("sudo", "-n", "zfs", "list", "-Hp", "-o", ",".join(names), dataset).rstrip("\n").split("\t")
    return dict(zip(names, values, strict=True))


def load_fixture(receipt):
    output = invoke(sys.executable, "-B", ROOT / "fixtures/orders/generate.py", "--database", DATABASE, "--full")
    loaded = json.loads(output)
    expected = json.loads((ROOT / "tests/cases/S002/expected.json").read_text())["fixture"]
    if loaded["status"] != "match" or any(loaded[k] != expected[k] for k in ("seed", "rows", "checksum")):
        raise RuntimeError("seed loader produced a different fixture")
    relation = invoke("psql", "-XqAtw", "-d", DATABASE, "-c", "SELECT pg_relation_filepath('public.orders')").strip()
    write(receipt.with_suffix(".json"), {"relation": relation, **{k: loaded[k] for k in ("seed", "rows", "checksum", "heap_bytes")}})
    receipt.write_text(str(time.monotonic_ns()))


def pg_ctl(program, receipt, args):
    subprocess.run([program, *args], check=True)
    if args[-3:] == ["-m", "fast", "stop"]:
        receipt.write_text(str(time.monotonic_ns()))


def interrupt_after_slot(program, receipt, args):
    sql = sys.stdin.buffer.read()
    done = subprocess.run([program, *args], input=sql)
    if done.returncode == 0 and sql.strip() == b"SELECT pg_create_logical_replication_slot('tyn_ev', 'pgoutput')":
        receipt.write_text("slot_created\n")
        return 4
    return done.returncode


def duration(loaded, stopped):
    start, end = (int(path.read_text()) for path in (loaded, stopped))
    if not 0 < start < end:
        raise ValueError("seed phase timestamps are out of order")
    return end - start


def datasets():
    return set(invoke("sudo", "-n", "zfs", "list", "-H", "-r", "-t", "filesystem,snapshot", "-o", "name", PARENT).splitlines())


def verify_seed(options, dataset, manifest, relation):
    properties = dataset_properties(dataset)
    snapshots = {name for name in datasets() if name.startswith(f"{dataset}@")}
    if (properties["recordsize"], properties["readonly"], properties["mounted"]) != ("16384", "on", "yes") or snapshots != {f"{dataset}@seed"}:
        raise Stop("mismatch", "the seed dataset differs from the expected 16 KiB read-only snapshot")
    mount = Path(properties["mountpoint"])
    data = mount / "data"
    relation_path = (data / relation).resolve(strict=True)
    if mount != MOUNT / dataset.rsplit("/", 1)[1] or not relation_path.is_relative_to(data.resolve()):
        raise ValueError("invalid seed mount or relation path")
    block_size = relation_path.stat().st_blksize
    if block_size != 16384:
        raise Stop("mismatch", "the orders table file does not have a 16 KiB block size")
    try:
        (mount / "readonly-probe").touch(exist_ok=False)
    except OSError as error:
        if error.errno != errno.EROFS:
            raise
    else:
        raise Stop("mismatch", "a write to the published seed succeeded")
    fields = dict(line.split(":", 1) for line in invoke(options.pg_bin / "pg_controldata", data).splitlines() if ":" in line)
    state = fields["Database cluster state"].strip()
    system_id = int(fields["Database system identifier"].strip())
    if state != "shut down" or manifest["system_identifier"] != system_id or manifest["snapshot"] not in snapshots:
        raise Stop("mismatch", "the seed control file or snapshot disagrees with the manifest")
    return {"block_size": block_size, "control_state": state, "snapshot": manifest["snapshot"],
            "properties": properties, "manifest_digest": manifest["manifest_digest"], "system_identifier": system_id}


def fixture_checksum():
    """The query that the loader itself checks its table with."""
    spec = importlib.util.spec_from_file_location("orders_generate", ROOT / "fixtures/orders/generate.py")
    generate = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(generate)
    return generate.CHECKSUM


def scratch_checks(options, data, manifest):
    """Start copies of the published seed: slot position, fixture checksum, K01 by hand, and the seed afterwards."""
    expected = json.loads((ROOT / "tests/cases/S002/expected.json").read_text())["fixture"]
    wanted = [str(expected["rows"]), expected["checksum"]]
    found = {}
    with tempfile.TemporaryDirectory(prefix="tyn-scratch-", dir="/tmp") as temporary:
        temporary = Path(temporary)

        def on_copy(name, work):
            copy = temporary / name
            invoke("cp", "-a", data, copy)
            invoke(options.pg_bin / "pg_ctl", "-D", copy, "-w", "-l", temporary / f"{name}.log", "-o",
                   f"-k {temporary} -p 5432 -c listen_addresses=''", "start")
            try:
                def sql(*text):
                    return invoke(options.pg_bin / "psql", "-XqAtw", "-v", "ON_ERROR_STOP=1", "-h", temporary,
                                  "-p", "5432", "-U", "tyn_control", "-d", DATABASE, *text).strip()

                return work(sql)
            finally:
                invoke(options.pg_bin / "pg_ctl", "-D", copy, "-w", "-m", "immediate", "stop")

        def rows(sql):
            return [sql("-c", "SELECT count(*) FROM orders"), sql("-c", fixture_checksum())]

        def first(sql):
            found["slot_position"] = sql("-c", "SELECT confirmed_flush_lsn FROM pg_replication_slots "
                                              "WHERE slot_name = 'tyn_ev'")
            found["rows"] = rows(sql)
            status = "SELECT status FROM orders WHERE id = 7"
            before = sql("-c", status)
            sql("-f", ROOT / "fixtures/kcases/k01.sql")
            found["k01_by_hand"] = [before, sql("-c", status), sql("-c", "SELECT count(*) FROM orders")]

        on_copy("first", first)
        on_copy("again", lambda sql: found.update(rows_after=rows(sql)))
    checks = {"slot position is C0": found["slot_position"] == manifest["start_position"],
              "rows are the fixture": found["rows"] == wanted,
              "K01 by hand": found["k01_by_hand"] == ["0", "1", wanted[0]],
              "the published seed is unchanged": found["rows_after"] == wanted}
    wrong = [name for name, held in checks.items() if not held]
    if wrong:
        raise Stop("mismatch", f"a scratch copy of the seed differs: {', '.join(wrong)}")
    return {"status": "match", "checks": list(checks)}


def signing_checks(options, manifest_path, folder):
    """The product's own refusals, run for real. Every command's exit code and error text is kept."""
    folder.mkdir()
    record = folder / "signing.json"
    refused = f"tyn/seeds/refused-{uuid.uuid4().hex}"
    with tempfile.TemporaryDirectory(prefix="tyn-signing-", dir="/tmp") as temporary:
        temporary = Path(temporary)
        other, exposed = temporary / "other.key", temporary / "open.key"
        for key, mode in ((other, 0o600), (exposed, 0o644)):
            key.write_text(secrets.token_hex(32) + "\n")
            key.chmod(mode)
        environment = {**os.environ, "LC_ALL": "C"}
        trusted = environment.get("TYN_SEED_TRUSTED_KEYS", "")

        def run(command, **changes):
            chosen = {name: value for name, value in {**environment, **changes}.items() if value is not None}
            done = subprocess.run([str(part) for part in command], cwd=ROOT, env=chosen, capture_output=True,
                                  text=True, stdin=subprocess.DEVNULL, timeout=600)
            return {"command": [str(part) for part in command], "exit_code": done.returncode,
                    "stdout": done.stdout, "stderr": done.stderr}

        strangers = temporary / "strangers"
        strangers.write_text(run([options.tynbase, "seed", "public-key"], TYN_SEED_SIGNING_KEY=str(other))["stdout"])
        original, signature = manifest_path.read_bytes(), Path(f"{manifest_path}.sig").read_bytes()

        def copy(name, data=original, detached=signature):
            path = temporary / f"{name}.json"
            path.write_bytes(data)
            if detached is not None:
                Path(f"{path}.sig").write_bytes(detached)
            return path

        def verify(path, **changes):
            return run([options.tynbase, "seed", "verify", "--manifest", path], **changes)

        at = signature.index(b'"signature":"') + len(b'"signature":"')
        flipped = signature[:at] + (b"1" if signature[at:at + 1] == b"0" else b"0") + signature[at + 1:]
        changed = original.replace(b"tyn-seed/1", b"tyn-seed/2", 1)
        cases = {
            "missing signature": ("no signature", verify(copy("unsigned", detached=None))),
            "unknown key": ("unknown signing key", verify(copy("unknown"), TYN_SEED_TRUSTED_KEYS=str(strangers))),
            "changed manifest byte": ("manifest bytes changed", verify(copy("manifest-byte", data=changed))),
            "changed signature byte": ("signature does not match the manifest",
                                       verify(copy("signature-byte", detached=flipped))),
            "trusted file missing": ("trusted keys cannot be read",
                                     verify(copy("untrusted"), TYN_SEED_TRUSTED_KEYS=str(temporary / "absent"))),
            "open private key": ("signing key is open to other users",
                                 run([options.tynbase, "seed", "public-key"], TYN_SEED_SIGNING_KEY=str(exposed))),
            "build without a key": ("no signing key", run(
                [options.tynbase, "seed", "build", "--pg-bin", options.pg_bin, "--dataset", refused,
                 "--database", DATABASE, "--tenant", uuid.uuid4(), "--project", uuid.uuid4(),
                 "--manifest", temporary / "refused.json", "--", "true"], TYN_SEED_SIGNING_KEY=None)),
        }
        wrong = [name for name, (reason, done) in cases.items()
                 if done["exit_code"] != 4 or f"seed_mismatch: {reason}" not in done["stderr"]]
        if (temporary / "refused.json").exists() or refused in datasets():
            wrong.append("build without a key left something behind")
        judge = ROOT / "tools/oracle/check_seed_signature.py"
        independent = {"status": "pending", "reason": "the checker is not in this checkout"}
        if judge.is_file():
            independent = run([sys.executable, "-B", judge, manifest_path, trusted])
            independent["status"] = {0: "match", 1: "mismatch"}.get(independent["exit_code"], "pending")
    write(record, {"refusals": {name: done for name, (_, done) in cases.items()}, "independent": independent})
    if wrong or independent["status"] == "mismatch":
        raise Stop("mismatch", f"seed signing: {', '.join(wrong) or 'the independent checker disagrees'}")
    return {"status": "match", "refusals": len(cases), "independent": independent["status"]}


def build(options, directory, dataset, sample, interrupt=False):
    with tempfile.TemporaryDirectory(prefix="tyn-seed-timing-") as temp:
        binaries = Path(temp)
        loaded, stopped = binaries / "loaded.ns", binaries / "stopped.ns"
        slot = binaries / "slot"
        hooks = {"pg_ctl": ("_pg_ctl", stopped)}
        if interrupt:
            hooks["psql"] = ("_interrupt", slot)
        for name in ("postgres", "initdb", "psql", "pg_controldata", "pg_ctl"):
            binary, original = binaries / name, options.pg_bin / name
            if name in hooks:
                mode, receipt = hooks[name]
                hook = shlex.join([sys.executable, "-B", str(HERE), mode, str(original), str(receipt)])
                binary.write_text(f'#!/bin/sh\nexec {hook} "$@"\n')
                binary.chmod(0o700)
            else:
                binary.symlink_to(original)
        manifest_path = directory / "manifest.json"
        command = [options.tynbase, "seed", "build", "--pg-bin", binaries, "--dataset", dataset,
                   "--database", DATABASE, "--tenant", str(uuid.uuid4()), "--project", str(uuid.uuid4()),
                   "--manifest", manifest_path, "--sudo", "--", sys.executable, "-B", HERE, "_load", loaded]
        elapsed = time.monotonic_ns()
        process = subprocess.Popen(command, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                   stdin=subprocess.DEVNULL, start_new_session=True)
        try:
            process.communicate(timeout=600)
        finally:
            stop_group(process)
            sample["exit_code"] = process.returncode
        if interrupt:
            if not slot.exists():
                raise RuntimeError("seed build stopped before the slot fault was injected")
            if (process.returncode != 4 or manifest_path.exists() or stopped.exists()
                    or any(name.startswith(f"{dataset}@") for name in datasets())):
                raise Stop("mismatch", "an interrupted seed build was not safely refused")
            sample.update(slot_created=True, manifest_published=False, snapshot_published=False)
            return
        if process.returncode:
            raise RuntimeError("seed build failed before publishing")
        sample["build_ns"] = time.monotonic_ns() - elapsed
        sample["prepare_ns"] = duration(loaded, stopped)
        sample["loaded_ns"], sample["stopped_ns"] = (int(path.read_text()) for path in (loaded, stopped))
        sample["fixture"] = json.loads(loaded.with_suffix(".json").read_text())
        invoke(options.tynbase, "seed", "verify", "--manifest", manifest_path)
        manifest = json.loads(manifest_path.read_text())
        sample["seed"] = verify_seed(options, dataset, manifest, sample["fixture"].pop("relation"))
        if options.check_scratch:
            data = Path(sample["seed"]["properties"]["mountpoint"]) / "data"
            sample["scratch"] = scratch_checks(options, data, manifest)
            sample["signing"] = signing_checks(options, manifest_path, directory.parent / "signing")


def cleanup(dataset):
    present = datasets()
    if dataset not in present:
        return "absent"
    properties = invoke("sudo", "-n", "zfs", "list", "-H", "-o", "mountpoint,mounted", dataset).strip()
    mount, mounted = properties.split("\t")
    if mounted != "yes" or Path(mount) != MOUNT / dataset.rsplit("/", 1)[1]:
        raise RuntimeError(f"check {dataset} manually before cleanup")
    try:
        (Path(mount) / "data/postmaster.pid").stat()
    except FileNotFoundError:
        pass
    else:
        raise RuntimeError(f"check {dataset} manually before cleanup")
    snapshot = f"{dataset}@seed"
    if snapshot in present:
        clones = invoke("sudo", "-n", "zfs", "get", "-H", "-o", "value", "clones", snapshot).strip()
        if clones != "-":
            raise RuntimeError("the seed snapshot still has dependent clones")
        invoke("sudo", "-n", "zfs", "destroy", snapshot)
    invoke("sudo", "-n", "zfs", "destroy", dataset)
    remaining = datasets()
    if dataset in remaining or snapshot in remaining:
        raise RuntimeError("seed dataset or snapshot remains after undo")
    return "destroyed"


def stock_suite(build, version):
    source = build / "src"
    regress = source / "test/regress"
    configured = (source / "Makefile.global").read_text()
    if not re.search(rf"^VERSION\s*=\s*{re.escape(version)}[ \t]*$", configured, re.M):
        raise ValueError("the configured stock PostgreSQL tree must match the pinned release")
    schedule = (regress / "parallel_schedule").read_bytes()
    count = sum(len(line.split()) - 1 for line in schedule.splitlines() if line.startswith(b"test:"))
    if not count or not (regress / "GNUmakefile").is_file():
        raise ValueError("the configured stock tree must contain the core regression suite")
    if not all(path.is_file() and os.access(path, os.X_OK)
               for path in (source / "backend/postgres", regress / "pg_regress")):
        raise ValueError("build the stock PostgreSQL server and pg_regress before acceptance")
    if invoke(source / "backend/postgres", "--version").strip() != f"postgres (PostgreSQL) {version}":
        raise ValueError("the prebuilt stock PostgreSQL binary must match the pinned release")
    return regress, count, hashlib.sha256(schedule).hexdigest()


def stock_regression(suite, directory, version):
    """Run the upstream core schedule in the configured stock tree's temporary installation."""
    regress, count, schedule_digest = suite
    directory.mkdir(mode=0o700)
    transcript = directory / "stdout.log"
    temporary = Path(tempfile.mkdtemp(prefix="tyn-pg-regress-", dir="/tmp"))
    instance = temporary / "instance"
    extra = shlex.join([f"--outputdir={directory}", f"--temp-instance={instance}"]).replace("$", "$$")
    receipt = {"status": "unfinished", "postgresql": version, "scheduled_tests": count,
               "schedule_sha256": schedule_digest, "log": f"{directory.name}/stdout.log"}
    env = {"PATH": os.environ.get("PATH", os.defpath), "LC_ALL": "C"}
    try:
        with transcript.open("xb") as log:
            process = subprocess.Popen(["make", "-C", str(regress), "check", "EXTRA_TESTS=",
                                        f"EXTRA_REGRESS_OPTS={extra}"],
                                       stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
                                       env=env, start_new_session=True)
            try:
                receipt["exit_code"] = process.wait(timeout=600)
            finally:
                stop_group(process)
        output = transcript.read_text(errors="replace")
        if receipt["exit_code"] == 0 and re.search(rf"^(?:# )?All {count} tests passed\.$", output, re.M):
            receipt["status"] = "match"
        elif receipt["exit_code"] and re.search(rf"^(?:# )?[1-9][0-9]* of {count} tests failed\.$", output, re.M):
            receipt["status"] = "mismatch"
        else:
            receipt["reason"] = "the core suite did not produce a complete result"
    except (OSError, subprocess.SubprocessError, SystemExit, KeyboardInterrupt):
        receipt["reason"] = "the core suite could not finish"
    finally:
        if (instance / "data/postmaster.pid").exists():
            receipt.update(status="unfinished", recovery_dir=str(temporary),
                           reason="the temporary stock PostgreSQL shutdown is unconfirmed")
        else:
            shutil.rmtree(temporary)
    return receipt


def timing_result(result, baseline=None, accepted_baseline=None):
    result["maximum_ns"] = max(sample["prepare_ns"] for sample in result["samples"])
    result["absolute_outcome"] = "within_limit" if result["maximum_ns"] <= LIMIT_NS else "over_limit"
    relative = compare(result, baseline, BUILDS, accepted_baseline)
    return "mismatch" if relative == "mismatch" else "inconclusive"


TIMINGS = ("build_ns", "prepare_ns", "loaded_ns", "stopped_ns")
# The checks this run can close, by the name they are listed under while they are open.
SUITE, SCRATCH, CHECKER, UNDONE = ("stock PostgreSQL regression suite", "scratch seed checks",
                                  "K01 by the stock checker", "previous-build K01/K02 after undo")
REFUSALS, SIGNED = "seed signing refusals", "seed signature by the independent checker"
BUDGETS = "BM-01.c on the previous build after undo"  # the checker's "all" case on that build


def stock_checks(options, folder, result, suite):
    """The checks that use a stock server: the regression suite, K01 by the checker, and the previous build."""
    pending = result["pending_checks"]
    def attempt(check, *arguments, failed="unfinished"):
        try:  # one check that cannot run must not hide what another one found
            return check(*arguments)
        except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as error:
            print(f"accept S002: {type(error).__name__}: {error}", file=sys.stderr)
            return failed

    result["oracle_k01"] = attempt(stock_case, ROOT, "K01", folder, options.pg_bin)
    result["previous_build"] = attempt(lambda: previous_build(folder, options.pg_bin, due=("K01", "K02", "all")),
                                       failed={"status": "unfinished"})
    if suite is not None:
        result["stock_regression"] = attempt(stock_regression, suite, folder / "stock-regression",
                                             result["versions"]["postgresql"], failed={"status": "unfinished"})
    states = {CHECKER: result["oracle_k01"], UNDONE: result["previous_build"]["status"],
              BUDGETS: result["previous_build"].get("cases", {}).get("all"), SUITE: result["stock_regression"]["status"]}
    for name, state in states.items():
        if state == "match" and name in pending:
            pending.remove(name)
    found = set(states.values())
    return next((state for state in ("mismatch", "unfinished", "pending") if state in found), "match")


def two_verdicts(result, failed):
    """Correctness from the builds, the stock suite and the checks left open; timing from the build times."""
    wanted = [name for name in result["pending_checks"] if name != "relative baseline"]
    done = all(result.get(name, {}).get("status") == "match" for name in ("stock_regression", "undo"))
    correct = ["mismatch" if failed else "pending" if wanted or not done else "match"]
    measured = any("prepare_ns" in sample for sample in result["samples"])
    relative = result.get("relative_baseline", {}).get("status")
    return verdicts(correct, ["mismatch" if relative == "mismatch" else "inconclusive"] if measured else [])


SEED_TEST = "a_seed_is_built"
ZFS_DUE = [REFUSALS, SIGNED, BUDGETS, "16 KiB recordsize and block size", "one read-only snapshot",
           "interrupted build on a dataset",
           "scratch copy of the published seed", "destroy by exact name after listing clones"]


def postgres_run(options):
    """The seed builder on a plain folder and the stock checks. It fills no check that the card asks of ZFS."""
    pins = tomllib.loads((ROOT / "versions.toml").read_text())
    try:
        sha = clean_head()
        found = invoke(options.pg_bin / "postgres", "--version").split()[2]
        if (found, platform.python_version()) != (pins["postgresql"]["version"], pins["python"]["version"]):
            raise ValueError("PostgreSQL or Python is not the pin")
        suite = (stock_suite(options.pg_regress_build.resolve(), found)
                 if options.pg_regress_build is not None else None)
    except (OSError, RuntimeError, ValueError, IndexError) as error:
        print(f"accept S002: {error}", file=sys.stderr)
        return EXIT["usage"]
    folder = ROOT / "tests/results/S002" / uuid.uuid4().hex
    folder.mkdir(parents=True)
    result = {"host": "postgres", "scope": "correctness-only", "sha": sha, "zfs_due": ZFS_DUE,
              "versions": {"postgresql": found}, "stock_regression": {"status": "pending"},
              "pending_checks": [SUITE, CHECKER, UNDONE],
              "open_differences": []}
    try:
        done = subprocess.run(
            [sys.executable, "-B", "ci/with_postgres.py", "rustup", "run", pins["rust"]["version"], "cargo", "test",
             "--release", "--locked", "-p", "tyn-cell", "--test", "seed", "--", "--ignored", "--exact", SEED_TEST],
            cwd=ROOT, env={**os.environ, "TYN_PG_BIN": str(options.pg_bin)}, capture_output=True, text=True,
            timeout=900)
        (folder / "seed-test.log").write_text(done.stdout + done.stderr)
        ran = re.findall(rf"^test {SEED_TEST} \.\.\. (\S+)$", done.stdout, re.M)
        result["seed_test"] = ("match" if done.returncode == 0 and ran == ["ok"] else
                               "mismatch" if ran == ["FAILED"] else "unfinished")
        checked = stock_checks(options, folder, result, suite)
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as error:
        result["seed_test"], checked = result.get("seed_test", "unfinished"), "unfinished"
        result["reason"] = f"incomplete run ({type(error).__name__})"
    wrong = "mismatch" in (checked, result["seed_test"])
    passed = result["seed_test"] == "match" and not result["pending_checks"]
    # Correctness stays pending: the ZFS checks above are part of it.
    result.update(status="mismatch" if wrong else "inconclusive", timing="not measured",
                  correctness="mismatch" if wrong else "pending", postgres_checks=
                  "mismatch" if wrong else "match" if passed else "pending")
    write(folder / "run.json", result)
    seal(folder)
    print(json.dumps({name: result[name] for name in ("status", "correctness", "timing", "postgres_checks", "host")}
                     | {"results": str(folder)}))
    return EXIT[result["status"]]


def preflight(options):
    facts = options.host_facts.read_text()
    if platform.system() != "Linux" or not facts.strip() or REHEARSAL_MARK in facts:
        raise ValueError("BM-12.b requires a measured Linux host")
    if options.correctness_only:
        cpus, memory = os.cpu_count(), os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE")
        options.host = f"correctness-only-{cpus}vcpu-{memory // 2**30}GiB"
        return facts, measured_versions(options.pg_bin, None)
    if options.host in SMALL_HOSTS and (REDUCED_MARK not in facts or not small_host_size(facts, options.host)):
        raise ValueError("a small measured host requires reduced setup and its CPUs and visible RAM")
    if options.host == "H1" and REDUCED_MARK in facts:
        raise ValueError("these facts are for a reduced host")
    return facts, measured_versions(options.pg_bin, options.host)


def main(args):
    if args[:1] == ["_pg_ctl"]:
        pg_ctl(args[1], Path(args[2]), args[3:])
        return 0
    if args[:1] == ["_load"]:
        load_fixture(Path(args[1]))
        return 0
    if args[:1] == ["_interrupt"]:
        return interrupt_after_slot(args[1], Path(args[2]), args[3:])
    parser = argparse.ArgumentParser(prog="ci/run accept", allow_abbrev=False)
    parser.add_argument("step", choices=["S002"])
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--host", choices=["H1", *SMALL_HOSTS])
    mode.add_argument("--correctness-only", action="store_true",
                      help="any ZFS host with the pinned versions and dataset settings; no timing")
    mode.add_argument("--postgres", action="store_true", help="the checks that need only PostgreSQL; no ZFS")
    parser.add_argument("--host-facts", type=Path)
    parser.add_argument("--pg-bin", type=lambda path: Path(path).resolve(), default=Path("/usr/lib/postgresql/18/bin"))
    parser.add_argument("--baseline", type=Path, help="sealed BM-12.b paired timing receipt on the same host type")
    parser.add_argument("--accepted-baseline", nargs=2, metavar=("SHA", "BINARY_SHA256"),
                        help="approved reference revision and binary digest for --baseline")
    parser.add_argument("--pg-regress-build", type=Path,
                        help="configured, built stock PostgreSQL source tree at the pinned release")
    options = parser.parse_args(args)
    options.check_scratch = False
    if options.pg_regress_build is None:
        print("accept S002: no --pg-regress-build, so the stock regression suite stays pending", file=sys.stderr)
    if options.postgres:
        return postgres_run(options)
    if options.host_facts is None:
        parser.error("--host-facts is required")
    try:
        facts, versions = preflight(options)
        sha = clean_head()
        suite = (stock_suite(options.pg_regress_build.resolve(), versions["postgresql"])
                 if options.pg_regress_build is not None else None)
    except (OSError, RuntimeError, ValueError, IndexError) as error:
        print(f"accept S002: {error}", file=sys.stderr)
        return EXIT["usage"]

    run_id = uuid.uuid4().hex
    folder = ROOT / "bench/results/S002" / run_id
    folder.mkdir(parents=True)
    (folder / "host-facts.txt").write_text(facts)
    samples = []
    fault = {}
    result = {"benchmark": "BM-12.b", "profile": "P1", "host": options.host, "sha": sha,
              "versions": versions, "run_id": run_id, "limit_ns": LIMIT_NS,
              "interrupted_build": fault, "samples": samples, "stock_regression": {"status": "pending"},
              "pending_checks": ["relative baseline", SUITE, SCRATCH, CHECKER, UNDONE, REFUSALS, SIGNED, BUDGETS],
              "open_differences": [],
              "undo": {"status": "pending"}}
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(EXIT["unfinished"]))
    status = "unfinished"
    failed = False
    release = tempfile.TemporaryDirectory(prefix="tyn-bm12b-")
    try:
        result["build"] = release_build(Path(release.name), sha)
        result["binary_sha256"] = result["build"]["binary_sha256"]
        options.tynbase = Path(release.name) / "tynbase"
        for number in range(2 if options.correctness_only else BUILDS + 1):
            interrupt = number == 0
            options.check_scratch = number == 1
            dataset = f"{PARENT}/bm12b-{run_id}-{number}"
            if dataset in datasets():
                raise RuntimeError("seed dataset already exists")
            directory = folder / str(number)
            directory.mkdir()
            sample = fault if interrupt else {}
            sample.update(dataset=dataset, status="unfinished")
            if not interrupt:
                samples.append(sample)
            try:
                build(options, directory, dataset, sample, interrupt)
                sample["status"] = "match"
                if "scratch" in sample:
                    result["pending_checks"].remove(SCRATCH)
                if "signing" in sample:
                    result["pending_checks"].remove(REFUSALS)
                    if sample["signing"]["independent"] == "match":
                        result["pending_checks"].remove(SIGNED)
            except Stop as error:
                sample["status"] = error.status
                raise
            finally:
                try:
                    sample["cleanup"] = cleanup(dataset)
                except (OSError, RuntimeError, ValueError) as error:
                    sample["cleanup_error"] = str(error)
                finally:
                    write(folder / "run.json", result)
            if "cleanup_error" in sample:
                raise RuntimeError("seed cleanup is unfinished")
            if not interrupt and sample["cleanup"] == "destroyed" and sample["status"] == "match":
                result["undo"] = {"status": "match", "dataset": dataset,
                                  "snapshot": f"{dataset}@seed", "dependent_clones": 0, "both_absent": True}
        if options.correctness_only:
            for sample in samples:  # no time of this run can reach a verdict or a baseline
                for name in TIMINGS:
                    sample.pop(name, None)
            status, result["reason"] = "inconclusive", "no timing on a correctness-only host"
        else:
            status = timing_result(result, options.baseline, options.accepted_baseline)
            result["reason"] = ("the relative seed-build limit was exceeded" if status == "mismatch"
                                else "S002 has outstanding checks and review")
        checked = stock_checks(options, folder, result, suite)
        if checked == "mismatch":
            status, result["reason"], failed = "mismatch", "a stock server check failed", True
        elif checked == "unfinished" and status != "mismatch":
            status, result["reason"] = "unfinished", "a stock server check did not finish"
    except Stop as error:
        status = error.status
        failed = status == "mismatch"
        result["reason"] = str(error)
    except (OSError, RuntimeError, ValueError, KeyError, TypeError, SystemExit, KeyboardInterrupt, subprocess.TimeoutExpired) as error:
        if status != "mismatch":
            status = "unfinished"
        result["reason"] = "interrupted or timed out" if isinstance(error, (SystemExit, KeyboardInterrupt, subprocess.TimeoutExpired)) else str(error)
    finally:
        release.cleanup()
        result.update(status=status, **two_verdicts(result, failed))
        write(folder / "run.json", result)
        seal(folder)
    print(json.dumps({"status": status, "correctness": result["correctness"], "timing": result["timing"],
                      "host": options.host, "results": str(folder)}))
    return EXIT[status]


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
