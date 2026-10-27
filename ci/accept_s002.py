#!/usr/bin/env python3
"""Run BM-12.b against fresh measured-host ZFS datasets."""

import argparse
import errno
import hashlib
import json
import os
import platform
import shlex
import signal
import subprocess
import sys
import tempfile
import time
import tomllib
import uuid
from pathlib import Path

from accept import EXIT, REDUCED_MARK, REHEARSAL_MARK, ROOT, SMALL, Stop, seal, small_host_size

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
    properties = invoke("sudo", "-n", "zfs", "list", "-Hp", "-o", "recordsize,readonly,mounted,mountpoint", dataset)
    recordsize, readonly, mounted, mount = properties.rstrip("\n").split("\t")
    snapshots = {name for name in datasets() if name.startswith(f"{dataset}@")}
    if (recordsize, readonly, mounted) != ("16384", "on", "yes") or snapshots != {f"{dataset}@seed"}:
        raise Stop("mismatch", "the seed dataset differs from the expected 16 KiB read-only snapshot")
    mount = Path(mount)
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
    return {"block_size": block_size, "readonly": True, "control_state": state, "snapshot": manifest["snapshot"]}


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
        if interrupt:
            done = subprocess.run(command, cwd=ROOT, capture_output=True, stdin=subprocess.DEVNULL)
            if not slot.exists():
                raise RuntimeError("seed build stopped before the slot fault was injected")
            if (done.returncode != 4 or manifest_path.exists() or stopped.exists()
                    or any(name.startswith(f"{dataset}@") for name in datasets())):
                raise Stop("mismatch", "an interrupted seed build was not safely refused")
            sample.update(slot_created=True, manifest_published=False, snapshot_published=False)
            return
        elapsed = time.monotonic_ns()
        invoke(*command)
        sample["build_ns"] = time.monotonic_ns() - elapsed
        sample["prepare_ns"] = duration(loaded, stopped)
        sample["fixture"] = json.loads(loaded.with_suffix(".json").read_text())
        manifest = json.loads(manifest_path.read_text())
        sample["seed"] = verify_seed(options, dataset, manifest, sample["fixture"].pop("relation"))


def cleanup(dataset):
    present = datasets()
    if dataset not in present:
        return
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
        invoke("sudo", "-n", "zfs", "destroy", snapshot)
    invoke("sudo", "-n", "zfs", "destroy", dataset)


def preflight(options):
    facts = options.host_facts.read_text()
    if platform.system() != "Linux" or not facts.strip() or REHEARSAL_MARK in facts:
        raise ValueError("BM-12.b requires a measured Linux host")
    if options.host == SMALL and (REDUCED_MARK not in facts or not small_host_size(facts)):
        raise ValueError("H1-S requires reduced setup, at least 4 vCPU and 30 GiB visible RAM")
    if options.host == "H1" and REDUCED_MARK in facts:
        raise ValueError("these facts are for a reduced host")
    pins = tomllib.loads((ROOT / "versions.toml").read_text())
    if platform.release() != pins["kernel"]["release"] or platform.python_version() != pins["python"]["version"]:
        raise ValueError("use the pinned kernel and Python on the measured host")
    if Path("/sys/module/zfs/version").read_text().strip().split("-", 1)[0] != pins["zfs"]["version"]:
        raise ValueError("use the pinned ZFS module on the measured host")
    if invoke(options.pg_bin / "postgres", "--version").split()[2] != pins["postgresql"]["version"]:
        raise ValueError("use the pinned PostgreSQL build")
    if invoke("git", "status", "--porcelain", "--", ".", ":(exclude)bench/results", ":(exclude)tests/results").strip():
        raise ValueError("the tree has changes")
    return facts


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
    parser.add_argument("--tynbase", type=lambda path: Path(path).resolve(), required=True)
    parser.add_argument("--pg-bin", type=lambda path: Path(path).resolve(), default=Path("/usr/lib/postgresql/18/bin"))
    options = parser.parse_args(args)
    try:
        facts = preflight(options)
        sha = invoke("git", "rev-parse", "HEAD").strip()
        binary_digest = hashlib.sha256(options.tynbase.read_bytes()).hexdigest()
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
              "binary_sha256": binary_digest, "run_id": run_id, "limit_ns": LIMIT_NS,
              "interrupted_build": fault, "samples": samples,
              "pending_checks": ["relative baseline", "stock PostgreSQL regression suite",
                                 "scratch seed checks", "prior-step acceptance and undo"]}
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(EXIT["unfinished"]))
    status = "unfinished"
    try:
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
                    cleanup(dataset)
                except (OSError, RuntimeError, ValueError) as error:
                    sample["cleanup_error"] = str(error)
                finally:
                    write(folder / "run.json", result)
            if "cleanup_error" in sample:
                raise RuntimeError("seed cleanup is unfinished")
        result["maximum_ns"] = max(sample["prepare_ns"] for sample in samples)
        result["absolute_outcome"] = "within_limit" if result["maximum_ns"] <= LIMIT_NS else "over_limit"
        status = "inconclusive"
        result["reason"] = "The five raw durations need comparison with the step baseline and review."
    except Stop as error:
        status = error.status
        result["reason"] = str(error)
    except (OSError, RuntimeError, ValueError, KeyError, TypeError, SystemExit) as error:
        result["reason"] = str(error)
    finally:
        result["status"] = status
        write(folder / "run.json", result)
        seal(folder)
    print(json.dumps({"status": status, "host": options.host, "results": str(folder)}))
    return EXIT[status]


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
