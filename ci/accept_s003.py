#!/usr/bin/env python3
"""Drive S003 correctness checks and BM-04.a from the load host."""

import argparse
import json
import os
import platform
import re
import select
import shlex
import signal
import subprocess
import sys
import time
import tomllib
import uuid
from pathlib import Path

from accept import CASES, EXIT, REDUCED_MARK, REHEARSAL_MARK, ROOT, SMALL, Stop, seal, small_host_size
from generate import CHECKSUM

STARTS = 200
CYCLES = 100
LIMIT_NS = 1_500_000_000
READY_TIMEOUT = 35
FINISH_TIMEOUT = 180
PENDING_CASES = [case.upper() for case in CASES]
TIMINGS = ("clone_us", "submission_to_ready_us", "launch_to_first_log_us", "first_log_to_ready_us",
           "ready_to_noticed_us", "first_session_us", "control_write_us", "removal_us")


def write(path, value):
    path.write_text(json.dumps(value, indent=1) + "\n", encoding="utf-8")


def response(*command, **kwargs):
    return subprocess.run(command, cwd=ROOT, capture_output=True, text=True, timeout=FINISH_TIMEOUT, **kwargs)


def checked(*command, **kwargs):
    done = response(*command, **kwargs)
    if done.returncode:
        raise RuntimeError(f"{Path(command[0]).name} exited {done.returncode}")
    return done.stdout


class Remote:
    def __init__(self, options):
        self.settings = options

    def command(self, *parts):
        remote = f"cd {shlex.quote(self.settings.remote_root)} && exec {shlex.join(map(str, parts))}"
        return ["ssh", "-o", "BatchMode=yes", "--", self.settings.measured, remote]

    def helper(self, *parts, **kwargs):
        return checked(*self.command("target/pins/python/bin/python3", "-B", "ci/accept_s003.py", *parts), **kwargs)

    def cell(self, script, verify=None):
        options = self.settings
        command = self.command("env", f"PGDATABASE={options.database}", f"TYN_PG_BIN={options.pg_bin}",
                               options.tynbase, "cell", "run", "--seed", options.seed, "--script", script,
                               *(["--verify", verify] if verify else []))
        return CellRun(command)


class CellRun:
    def __init__(self, command):
        self.command = command

    def __enter__(self):
        self.submitted = time.monotonic_ns()
        self.process = subprocess.Popen(self.command, stdin=subprocess.DEVNULL,
                                        stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        return self

    def __exit__(self, *_):
        if self.process.poll() is None:
            self.process.kill()
        self.process.communicate()

    def ready(self):
        deadline = self.submitted + READY_TIMEOUT * 10**9
        pending = b""
        while b"\n" not in pending:
            left = (deadline - time.monotonic_ns()) / 10**9
            if left <= 0 or not select.select([self.process.stdout], [], [], left)[0]:
                raise TimeoutError("cell readiness deadline expired")
            block = os.read(self.process.stdout.fileno(), 4096)
            if not block:
                raise RuntimeError("cell exited before readiness")
            pending += block
            if len(pending) > 8192:
                raise ValueError("oversized cell response before readiness")
        line, _, self.pending = pending.partition(b"\n")
        elapsed = time.monotonic_ns() - self.submitted
        event = json.loads(line)
        if (not isinstance(event, dict) or event.get("event") != "ready"
                or not isinstance(event.get("attempt"), str) or not re.fullmatch(r"[0-9a-f]{32}", event["attempt"])
                or type(event.get("port")) is not int or not 49152 <= event["port"] <= 65535):
            raise ValueError("cell did not provide a valid ready event")
        return event, elapsed

    def finish(self, attempt, crashed=False):
        output, errors = self.process.communicate(timeout=FINISH_TIMEOUT)
        lines = (self.pending + output).splitlines()
        if not lines:
            raise ValueError("cell produced no final timings")
        timings = json.loads(lines[0])
        if not isinstance(timings, dict) or timings.get("attempt") != attempt:
            raise ValueError("cell timing record belongs to another attempt")
        if any(type(timings.get(key)) is not int or timings[key] < 0 for key in TIMINGS):
            raise ValueError("cell supplied incomplete timings")
        if crashed:
            if self.process.returncode != EXIT["unfinished"] or b"server_restarted" not in errors:
                raise Stop("mismatch", "backend crash did not end the attempt as server_restarted")
        elif self.process.returncode != 0:
            raise ValueError("cell exited unsuccessfully")
        return {key: timings.get(key) for key in TIMINGS}


def attempt_path(attempt):
    if not re.fullmatch(r"[0-9a-f]{32}", attempt):
        raise ValueError("invalid attempt ID")
    path = Path("/tmp") / f"tyn-cell-{attempt}"
    info = path.stat(follow_symlinks=False)
    if not path.is_dir() or path.is_symlink() or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise ValueError("attempt directory is not private and owned")
    return path


def evidence(attempt, verify):
    directory = attempt_path(attempt)
    recorded, dataset = (directory / "attempt").read_text().splitlines()
    if recorded != attempt or not re.fullmatch(rf"[a-zA-Z0-9_.-]+/workers/{attempt}", dataset):
        raise ValueError("invalid recorded dataset")
    present = checked("sudo", "-n", "zfs", "list", "-H", "-r", "-o", "name", dataset.rsplit("/", 1)[0]).splitlines()
    if dataset in present or any((directory / "socket").glob(".s.PGSQL.*")):
        raise ValueError("attempt left a dataset or socket behind")
    rows = (directory / "verify.log").read_text().splitlines() if verify else []
    print(json.dumps(rows))


def crash(attempt, port, database, pg_bin):
    socket = attempt_path(attempt) / "socket"
    if not 49152 <= int(port) <= 65535 or not re.fullmatch(r"[a-zA-Z0-9_]+", database):
        raise ValueError("invalid private branch endpoint")
    query = ("SELECT pid FROM pg_stat_activity WHERE application_name = 'tyn_accept_s003_crash' "
             "AND wait_event = 'PgSleep' AND datname = current_database()")
    command = [Path(pg_bin) / "psql", "-XqAtw", "-h", socket, "-p", port, "-U", "tyn_control", "-d", database,
               "-v", "ON_ERROR_STOP=1", "-c", query]
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        answer = checked(*command, env={}).strip()
        if answer.isdecimal() and int(answer) > 1:
            target = os.pidfd_open(int(answer))
            try:
                if checked(*command, env={}).strip() == answer:
                    signal.pidfd_send_signal(target, signal.SIGKILL)
                    return
            finally:
                os.close(target)
        time.sleep(0.05)
    raise RuntimeError("the private crash-test backend did not reach its wait")


def fixture_scripts(directory):
    path = Path(directory)
    if not re.fullmatch(r"/tmp/tyn-s003-[0-9a-f]{32}", directory):
        raise ValueError("invalid S003 fixture directory")
    path.mkdir(mode=0o700)
    (path / "noop.sql").write_text("SELECT 1;\n")
    (path / "seed.sql").write_text("SELECT count(*) FROM public.orders;\n" + CHECKSUM)
    (path / "branch.sql").write_text("SELECT status FROM public.orders WHERE id = 7;\n"
                                    "SELECT count(*) FROM public.orders;\n"
                                    "WITH orders AS (SELECT id, CASE WHEN id = 7 THEN 0 ELSE status END AS status, "
                                    "pad FROM public.orders)\n" + CHECKSUM)
    (path / "crash.sql").write_text("SET application_name = 'tyn_accept_s003_crash';\nSELECT pg_sleep(60);\n")


def ranks(samples):
    if len(samples) != STARTS or any(type(value) is not int or value <= 0 for value in samples):
        raise ValueError("BM-04.a needs 200 complete start samples")
    ordered = sorted(samples)
    return {"p95_ns": ordered[189], "lower_ns": ordered[-18], "upper_ns": ordered[-4]}


def run_once(remote, script, verify=None, inject_crash=False):
    with remote.cell(script, verify) as cell:
        event, elapsed = cell.ready()
        attempt = event["attempt"]
        if inject_crash:
            remote.helper("_crash", attempt, event["port"], remote.settings.database, remote.settings.pg_bin)
        timing = cell.finish(attempt, inject_crash)
    rows = json.loads(remote.helper("_evidence", attempt, "verify" if verify else "none"))
    return {"attempt": attempt, "client_ready_ns": elapsed, **timing}, rows


def main(args):
    helper = args[:1]
    if helper == ["_fixtures"]:
        fixture_scripts(args[1])
        return 0
    if helper == ["_evidence"]:
        evidence(args[1], args[2] == "verify")
        return 0
    if helper == ["_crash"]:
        crash(*args[1:])
        return 0
    parser = argparse.ArgumentParser(prog="ci/run accept", allow_abbrev=False)
    parser.add_argument("step", choices=["S003"])
    parser.add_argument("--host", choices=["H1", SMALL], required=True)
    parser.add_argument("--host-facts", type=Path, required=True)
    parser.add_argument("--measured", required=True, help="SSH alias of the measured host")
    parser.add_argument("--remote-root", required=True)
    parser.add_argument("--tynbase", required=True, help="path to the built binary on the measured host")
    parser.add_argument("--pg-bin", default="/usr/lib/postgresql/18/bin")
    parser.add_argument("--seed", required=True)
    parser.add_argument("--database", default="tyn_orders")
    options = parser.parse_args(args)
    if not re.fullmatch(r"[a-zA-Z0-9_]+", options.database):
        parser.error("--database must be a plain database name")
    if not Path(options.remote_root).is_absolute():
        parser.error("--remote-root must be an absolute path on the measured host")
    remote = Remote(options)
    try:
        facts = options.host_facts.read_text()
        if not facts.strip() or REHEARSAL_MARK in facts or (options.host == "H1" and REDUCED_MARK in facts):
            raise ValueError("host facts do not describe the selected measurement host")
        if options.host == SMALL and (REDUCED_MARK not in facts or not small_host_size(facts)):
            raise ValueError("H1-S requires reduced setup, at least 4 vCPU and 30 GiB visible RAM")
        sha = checked("git", "rev-parse", "HEAD").strip()
        if sha != checked(*remote.command("git", "rev-parse", "HEAD")).strip():
            raise ValueError("load and measured hosts have different build revisions")
        dirty = ("git", "status", "--porcelain", "--", ".", ":(exclude)bench/results", ":(exclude)tests/results")
        if checked(*dirty).strip() or checked(*remote.command(*dirty)).strip():
            raise ValueError("load and measured checkouts must be clean")
        boot_file = Path("/proc/sys/kernel/random/boot_id")
        if boot_file.read_text().strip() == checked(*remote.command("cat", boot_file)).strip():
            raise ValueError("BM-04.a needs a separate load host")
        pins = tomllib.loads((ROOT / "versions.toml").read_text())
        kernel = checked(*remote.command("uname", "-r")).strip()
        zfs = checked(*remote.command("cat", "/sys/module/zfs/version")).strip().split("-", 1)[0]
        if (kernel != pins["kernel"]["release"] or zfs != pins["zfs"]["version"]
                or platform.python_version() != pins["python"]["version"]):
            raise ValueError("use the pinned kernel, ZFS and load-host Python")
        binary_digest = checked(*remote.command("sha256sum", "--", options.tynbase)).split(maxsplit=1)[0]
        if not re.fullmatch(r"[0-9a-f]{64}", binary_digest):
            raise ValueError("invalid measured binary digest")
    except (OSError, RuntimeError, ValueError, IndexError, subprocess.SubprocessError) as error:
        print(f"accept S003: {error}", file=sys.stderr)
        return EXIT["usage"]

    run_id = uuid.uuid4().hex
    remote_dir = Path(f"/tmp/tyn-s003-{run_id}")
    cases = ROOT / "tests/results/S003" / run_id
    bench = ROOT / "bench/results/S003" / run_id
    cases.mkdir(parents=True)
    bench.mkdir(parents=True)
    (bench / "host-facts.txt").write_text(facts)
    correctness = {"host": options.host, "sha": sha, "run_id": run_id,
                   "branch_verdicts_pending": PENDING_CASES,
                   "faults_pending": ["manual postmaster restart after acknowledged commit", "cell killed before start"]}
    samples = []
    timing = {"benchmark": "BM-04.a", "profile": "P1", "host": options.host, "sha": sha,
              "run_id": run_id, "binary_sha256": binary_digest, "limit_ns": LIMIT_NS, "samples": samples,
              "pending_checks": ["relative baseline", "small-template comparison"]}
    status = "unfinished"
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(EXIT["unfinished"]))
    try:
        checked_cases = response(sys.executable, "-B", "tools/oracle/check.py", "all")
        oracle = json.loads(checked_cases.stdout)
        if not isinstance(oracle, dict):
            raise ValueError("the stock oracle returned a malformed result")
        if checked_cases.returncode:
            raise Stop("mismatch" if oracle.get("status") == "mismatch" else "unfinished",
                       "the stock oracle did not complete all cases successfully")
        if oracle.get("status") != "match" or oracle.get("cases") != dict.fromkeys(PENDING_CASES, "match"):
            raise Stop("mismatch", "the stock oracle did not match all 20 fixtures")
        correctness["stock_oracle"] = {"cases": oracle["cases"], "correct": len(PENDING_CASES), "false_passes": 0}
        remote.helper("_fixtures", remote_dir)
        _, before = run_once(remote, remote_dir / "noop.sql", remote_dir / "seed.sql")
        _, branch = run_once(remote, "fixtures/kcases/k01.sql", remote_dir / "branch.sql")
        fixture = json.loads((ROOT / "tests/cases/S002/expected.json").read_text())["fixture"]
        if before != [str(fixture["rows"]), fixture["checksum"]] or branch != ["1", *before]:
            raise Stop("mismatch", "K01 branch result or seed checksum differs from the expected fixture")
        correctness["k01_final_rows"] = "match"
        correctness["cycles_completed"] = 0
        for _ in range(CYCLES):
            run_once(remote, "fixtures/kcases/k01.sql")
            correctness["cycles_completed"] += 1
            write(cases / "cases.json", correctness)
        _, after = run_once(remote, remote_dir / "noop.sql", remote_dir / "seed.sql")
        if after != before:
            raise Stop("mismatch", "seed changed after 100 branch cycles")
        correctness["seed_checksum"] = "match"
        run_once(remote, remote_dir / "crash.sql", inject_crash=True)
        correctness["backend_crash"] = "server_restarted"
        for sequence in range(1, STARTS + 1):
            sample = {"sequence": sequence, "status": "unfinished"}
            samples.append(sample)
            try:
                observed, _ = run_once(remote, remote_dir / "noop.sql")
                sample.update(observed, status="match")
            finally:
                write(bench / "run.json", timing)
        timing.update(ranks([sample["client_ready_ns"] for sample in samples]))
        timing["absolute_outcome"] = ("match" if timing["upper_ns"] <= LIMIT_NS else
                                      "mismatch" if options.host == "H1" and timing["lower_ns"] > LIMIT_NS else "inconclusive")
        status = "mismatch" if timing["absolute_outcome"] == "mismatch" else "inconclusive"
    except Stop as error:
        status = error.status
        correctness["reason"] = str(error)
    except (OSError, RuntimeError, ValueError, KeyError, TypeError, subprocess.SubprocessError, SystemExit) as error:
        correctness["reason"] = str(error)
    finally:
        timing["status"] = "unfinished" if "absolute_outcome" not in timing else timing["absolute_outcome"]
        correctness["status"] = status
        write(cases / "cases.json", correctness)
        write(bench / "run.json", timing)
        seal(cases)
        seal(bench)
    print(json.dumps({"status": status, "host": options.host, "tests": str(cases), "benchmark": str(bench)}))
    return EXIT[status]


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
