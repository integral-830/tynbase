#!/usr/bin/env python3
"""Run BM-12.b against fresh measured-host ZFS datasets."""

import argparse
import errno
import hashlib
import json
import os
import platform
import re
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

from accept import EXIT, REDUCED_MARK, REHEARSAL_MARK, ROOT, SMALL, Stop, seal, small_host_size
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
    if any(seed_path is None or change != f"?? {seed_path}" for change in changes):
        raise ValueError("the measurement checkout must be clean")
    return invoke("git", "rev-parse", "HEAD").strip()


def measured_versions(pg_bin, host):
    pins = tomllib.loads((ROOT / "versions.toml").read_text())
    versions = {"kernel": platform.release(), "python": platform.python_version(),
                "zfs": Path("/sys/module/zfs/version").read_text().strip().split("-", 1)[0],
                "postgresql": invoke(Path(pg_bin) / "postgres", "--version").split()[2]}
    expected = {name: pins[name]["version"] for name in ("python", "zfs", "postgresql")}
    if versions != {**expected, "kernel": pins["kernel"]["release"]}:
        raise ValueError("the measured host must use the pinned kernel, ZFS, Python and PostgreSQL")
    if host == SMALL and not small_host_size(invoke("lscpu") + "\n" + invoke("free", "-b")):
        raise ValueError("the live H1-S host needs at least 4 vCPU and 30 GiB visible RAM")
    devices = re.findall(r"^\s+(/dev/\S+)\s+ONLINE\s", invoke("sudo", "-n", "zpool", "status", "-LP", "tyn"), re.M)
    if len(devices) != 1:
        raise ValueError("the tyn pool needs one online data disk")
    disk_bytes = int(invoke("lsblk", "-bndo", "SIZE", "-s", devices[0]).splitlines()[-1])
    arc = int(Path("/sys/module/zfs/parameters/zfs_arc_max").read_text())
    if disk_bytes < (REDUCED_BYTES if host == SMALL else MIN_BYTES) or arc != arc_bytes():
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
        manifest = json.loads(manifest_path.read_text())
        sample["seed"] = verify_seed(options, dataset, manifest, sample["fixture"].pop("relation"))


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


def preflight(options):
    facts = options.host_facts.read_text()
    if platform.system() != "Linux" or not facts.strip() or REHEARSAL_MARK in facts:
        raise ValueError("BM-12.b requires a measured Linux host")
    if options.host == SMALL and (REDUCED_MARK not in facts or not small_host_size(facts)):
        raise ValueError("H1-S requires reduced setup, at least 4 vCPU and 30 GiB visible RAM")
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
    parser.add_argument("--host", choices=["H1", SMALL], required=True)
    parser.add_argument("--host-facts", type=Path, required=True)
    parser.add_argument("--pg-bin", type=lambda path: Path(path).resolve(), default=Path("/usr/lib/postgresql/18/bin"))
    parser.add_argument("--baseline", type=Path, help="sealed BM-12.b paired timing receipt on the same host type")
    parser.add_argument("--accepted-baseline", nargs=2, metavar=("SHA", "BINARY_SHA256"),
                        help="approved reference revision and binary digest for --baseline")
    parser.add_argument("--pg-regress-build", type=Path,
                        help="configured, built stock PostgreSQL source tree at the pinned release")
    options = parser.parse_args(args)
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
              "pending_checks": ["relative baseline", "stock PostgreSQL regression suite",
                                 "scratch seed checks", "previous-build K01/K02/K15 and budget reruns after undo"],
              "undo": {"status": "pending"}}
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(EXIT["unfinished"]))
    status = "unfinished"
    release = tempfile.TemporaryDirectory(prefix="tyn-bm12b-")
    try:
        result["build"] = release_build(Path(release.name), sha)
        result["binary_sha256"] = result["build"]["binary_sha256"]
        options.tynbase = Path(release.name) / "tynbase"
        for number in range(BUILDS + 1):
            interrupt = number == 0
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
        status = timing_result(result, options.baseline, options.accepted_baseline)
        result["reason"] = ("the relative seed-build limit was exceeded" if status == "mismatch"
                            else "S002 has outstanding checks and review")
        if suite is not None:
            regression = stock_regression(suite, folder / "stock-regression", versions["postgresql"])
            result["stock_regression"] = regression
            if regression["status"] in ("match", "mismatch"):
                result["pending_checks"].remove("stock PostgreSQL regression suite")
            if regression["status"] == "mismatch":
                status, result["reason"] = "mismatch", "the stock PostgreSQL regression suite failed"
            elif regression["status"] == "unfinished" and status != "mismatch":
                status, result["reason"] = "unfinished", regression["reason"]
    except Stop as error:
        status = error.status
        result["reason"] = str(error)
    except (OSError, RuntimeError, ValueError, KeyError, TypeError, SystemExit, KeyboardInterrupt, subprocess.TimeoutExpired) as error:
        if status != "mismatch":
            status = "unfinished"
        result["reason"] = "interrupted or timed out" if isinstance(error, (SystemExit, KeyboardInterrupt, subprocess.TimeoutExpired)) else str(error)
    finally:
        release.cleanup()
        result["status"] = status
        write(folder / "run.json", result)
        seal(folder)
    print(json.dumps({"status": status, "host": options.host, "results": str(folder)}))
    return EXIT[status]


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
