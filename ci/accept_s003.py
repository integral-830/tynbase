#!/usr/bin/env python3
"""Drive S003 correctness checks and BM-04.a from the load host."""

import argparse
import hashlib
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

from accept import (CASES, EXIT, REDUCED_MARK, REHEARSAL_MARK, ROOT, SMALL_HOSTS, Stop, previous_build, seal, small_host_size,
                    verdicts, verify_seed_manifest)
from accept_baseline import compare
from accept_s002 import clean_head, dataset_properties, measured_versions, release_build, stop_group
from generate import CHECKSUM

STARTS = 200
CYCLES = 100
LIMIT_NS = 1_500_000_000
READY_TIMEOUT = 35
FINISH_TIMEOUT = 180
PENDING_CASES = [case.upper() for case in CASES]
TIMINGS = ("clone_us", "submission_to_ready_us", "launch_to_first_log_us", "first_log_to_ready_us",
           "ready_to_noticed_us", "first_session_us", "control_write_us", "removal_us")
# Test-only startup substitutions and the reason each refusal must give; the role digest check gives none.
REFUSALS = {"wrong-position": "worker does not have the inherited evidence slot at C0",
            "wrong-identifier": "wrong system identifier", "wrong-role": None}
# The last commit before the first S003 change. BM-01.c is the oracle over all cases.
S002_BUILD = {"revision": "793978a4c8d0cda2f594fd8a4e73e4fbf31aaf1e", "step": "S002"}
SUBSTITUTIONS, ORACLE = "startup verification substitutions", "stock PostgreSQL oracle K01 to K20"
UNDONE = "previous-build K01/K02/K15 after undo"
BUDGETS = "earlier budget reruns after undo"  # BM-01.c: the "all" case of undo_rerun
# Timing limits stay owed (founder, 27 December), so this one is no part of correctness.
NOT_MEASURED = ["not measured: BM-04.a on the previous build after an undo"]
TEMPLATE = "small-template comparison"
ZFS_DUE = [BUDGETS, "K01 final rows in a branch and in the seed", "destroy leaves no dataset, process or socket",
           "branch settings and dataset properties", "startup checks and control write", SUBSTITUTIONS,
           "seed unchanged across two branches and after 100 cycles", "killed session ends as server_restarted",
           "acknowledged commit recovered by hand", "cell killed before start", "branch final rows K01 to K14 and K19",
           "undo: clone destroyed, seed kept"]


def write(path, value):
    path.write_text(json.dumps(value, indent=1) + "\n", encoding="utf-8")


def response(*command, timeout=FINISH_TIMEOUT, **kwargs):
    return subprocess.run(command, cwd=ROOT, stdin=subprocess.DEVNULL, capture_output=True, text=True,
                          timeout=timeout, **kwargs)


def checked(*command, **kwargs):
    done = response(*command, **kwargs)
    if done.returncode:
        raise RuntimeError(f"{Path(command[0]).name} exited {done.returncode}")
    return done.stdout


class Remote:
    def __init__(self, options):
        self.settings = options
        self.attempts = []
        self.seen = set()
        self.untimed = getattr(options, "correctness_only", False)

    def command(self, *parts):
        remote = f"cd {shlex.quote(self.settings.remote_root)} && exec {shlex.join(map(str, parts))}"
        return ["ssh", "-T", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", "-o", "StdinNull=no",
                "--", self.settings.measured, remote]

    def helper(self, *parts, **kwargs):
        if parts[0] in ("_drill", "_branch_case"):
            timeout = kwargs.pop("timeout", FINISH_TIMEOUT)
            command = self.command("target/pins/python/bin/python3", "-B", "ci/accept_s003.py", "_supervise", str(timeout), *parts)
            return json.dumps(supervised_response(command, timeout, parts))
        return checked(*self.command("target/pins/python/bin/python3", "-B", "ci/accept_s003.py", *parts), **kwargs)

    def cell(self, directory, script, verify=None):
        options = self.settings
        command = self.command("target/pins/python/bin/python3", "-B", "ci/accept_s003.py", "_cell",
                               directory, options.database, options.pg_bin, options.seed, script,
                               *(["--verify", verify] if verify else []))
        return CellRun(command)


def helper_paths(parts):
    mode, directory, _, _, _, label = parts
    path = fixture_directory(str(directory))
    if (mode == "_drill" and label in ("before-start", "sync-crash", *REFUSALS)
            or mode == "_branch_case" and (label == "baseline" or re.fullmatch(r"K(?:0[1-9]|1[0-4]|19)", label))):
        name = f"{mode[1:]}-{label}"
        return path / f"{name}.json", path / f"{name}-transcript"
    raise ValueError("invalid supervised helper")


def helper_recovery(parts):
    path, transcript = helper_paths(parts)
    return {"status": "unfinished", "remote_receipt": str(path), "transcript_directory": str(transcript),
            "recovery": {"status": "required", "action": "On the measured host inspect this exact receipt and transcript. "
                         "Recover the attempt record and verify the clone identity, postmaster and socket before guarded teardown."}}


def atomic_receipt(path, receipt):
    temporary = path.with_suffix(".tmp")
    write(temporary, receipt)
    temporary.replace(path)


def supervised_response(command, timeout, parts):
    fallback = helper_recovery(parts)
    try:
        process = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    except OSError:
        return fallback
    watch, process.stdin = process.stdin, None
    cancelled = False
    try:
        try:
            output, _ = process.communicate(timeout=timeout)
        except (subprocess.TimeoutExpired, KeyboardInterrupt, SystemExit):
            cancelled = True
            watch.close()  # EOF requests measured-host cancellation and bounded cleanup.
            try:
                output, _ = process.communicate(timeout=60)
            except (subprocess.TimeoutExpired, KeyboardInterrupt, SystemExit):
                return fallback
        try:
            observed = json.loads(output)
        except (ValueError, TypeError):
            return fallback
        if not isinstance(observed, dict) or observed.get("remote_receipt") != fallback["remote_receipt"]:
            return fallback
        if cancelled or process.returncode:
            observed.update(status="unfinished", reason="supervised helper interrupted")
        return observed
    except (OSError, subprocess.SubprocessError):
        return fallback
    finally:
        watch.close()
        if process.returncode is None:
            try:
                process.kill()
                process.wait(timeout=5)
            except (OSError, subprocess.SubprocessError):
                pass


def supervise_helper(timeout, *parts):
    receipt_file, transcript = helper_paths(parts)
    transcript.mkdir(mode=0o700)
    atomic_receipt(receipt_file, helper_recovery(parts))
    cancelled = False

    def cancel(*_):
        nonlocal cancelled
        cancelled = True

    for sig in (signal.SIGHUP, signal.SIGTERM):
        signal.signal(sig, cancel)
    process = subprocess.Popen([sys.executable, "-B", str(ROOT / "ci/accept_s003.py"), *parts], cwd=ROOT,
                               stdin=subprocess.DEVNULL, start_new_session=True)
    deadline = time.monotonic() + timeout
    try:
        while (status := process.poll()) is None:
            if cancelled or time.monotonic() >= deadline or select.select([sys.stdin], [], [], 0.1)[0]:
                if process.poll() is None:
                    process.terminate()
                try:
                    process.wait(timeout=45)
                except subprocess.TimeoutExpired:
                    stop_group(process)
                return EXIT["unfinished"]
        return status if status >= 0 else EXIT["unfinished"]
    finally:
        stop_group(process)


class CellRun:
    def __init__(self, command):
        self.command = command

    def __enter__(self):
        self.submitted = time.monotonic_ns()
        self.process = subprocess.Popen(self.command, stdin=subprocess.PIPE,
                                        stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        # Keep the SSH input open when communicate() drains the output. EOF cancels the remote cell.
        self.watch, self.process.stdin = self.process.stdin, None
        self.drained = False
        self.errors = b""
        return self

    def __exit__(self, *_):
        self.watch.close()
        if not self.drained:
            try:
                _, self.errors = self.process.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                self.process.kill()
                _, self.errors = self.process.communicate()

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
        self.drained, self.errors = True, errors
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


def remote_cell(directory, database, pg_bin, seed, script, *verify):
    binary = fixture_directory(directory) / "tynbase"
    for sig in (signal.SIGHUP, signal.SIGTERM):
        signal.signal(sig, lambda *_: sys.exit(EXIT["unfinished"]))
    process = subprocess.Popen([binary, "cell", "run", "--seed", seed, "--script", script, *verify],
                               env={**os.environ, "PGDATABASE": database, "TYN_PG_BIN": pg_bin},
                               stdin=subprocess.DEVNULL, start_new_session=True)
    deadline = time.monotonic() + READY_TIMEOUT + FINISH_TIMEOUT
    try:
        while (status := process.poll()) is None:
            if time.monotonic() >= deadline or select.select([sys.stdin], [], [], 0.1)[0]:
                print("remote cell canceled or timed out", file=sys.stderr)
                return EXIT["unfinished"]
        return status if status >= 0 else EXIT["unfinished"]
    finally:
        stop_group(process)


def attempt_path(attempt):
    if not re.fullmatch(r"[0-9a-f]{32}", attempt):
        raise ValueError("invalid attempt ID")
    path = Path("/tmp") / f"tyn-cell-{attempt}"
    info = path.stat(follow_symlinks=False)
    if not path.is_dir() or path.is_symlink() or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise ValueError("attempt directory is not private and owned")
    return path


def recorded_dataset(directory, attempt):
    recorded, dataset = (directory / "attempt").read_text().splitlines()
    if recorded != attempt or not re.fullmatch(rf"[a-zA-Z0-9_.-]+/workers/{attempt}", dataset):
        raise ValueError("invalid recorded dataset")
    return dataset


def evidence(attempt, verify):
    directory = attempt_path(attempt)
    dataset = recorded_dataset(directory, attempt)
    present = checked("sudo", "-n", "zfs", "list", "-H", "-r", "-o", "name", dataset.rsplit("/", 1)[0]).splitlines()
    cleaned = {"dataset": dataset, "dataset_present": dataset in present,
               "socket_entries": sum(1 for _ in (directory / "socket").glob(".s.PGSQL.*"))}
    rows = (directory / "verify.log").read_text().splitlines() if verify else []
    print(json.dumps({"cleanup": cleaned, "rows": rows}))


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


def fixture_directory(directory):
    path = Path(directory)
    if not re.fullmatch(r"/tmp/tyn-s003-[0-9a-f]{32}", directory):
        raise ValueError("invalid S003 fixture directory")
    return path


def fixture_scripts(directory):
    path = fixture_directory(directory)
    path.mkdir(mode=0o700)
    (path / "noop.sql").write_text("SELECT 1;\n")
    (path / "seed.sql").write_text("SELECT count(*) FROM public.orders;\n" + CHECKSUM)
    (path / "branch.sql").write_text("SELECT status FROM public.orders WHERE id = 7;\n"
                                    "SELECT count(*) FROM public.orders;\n"
                                    "WITH orders AS (SELECT id, CASE WHEN id = 7 THEN 0 ELSE status END AS status, "
                                    "pad FROM public.orders)\n" + CHECKSUM)
    (path / "sync-crash.sql").write_text("BEGIN;\nSET LOCAL synchronous_commit=on;\nUPDATE public.orders SET status=1 WHERE id=7;\nCOMMIT;\n")
    (path / "crash.sql").write_text("SET application_name = 'tyn_accept_s003_crash';\nSELECT pg_sleep(60);\n")
    (path / "properties.sql").write_text("SELECT pg_sleep(15);\n")


def seed_path(seed):
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]*", seed):
        raise ValueError("invalid local seed ID")
    return Path("seeds") / f"{seed}.json"


def seed_receipt(path):
    verify_seed_manifest(ROOT / path)
    data = (ROOT / path).read_bytes()
    manifest = json.loads(data)
    dataset = manifest["dataset"]
    if not re.fullmatch(r"tyn/seeds/[a-zA-Z0-9_.-]+", dataset) or manifest["snapshot"] != f"{dataset}@seed":
        raise ValueError("the manifest must refer to a measured seed snapshot")
    keys = ("seed_id", "dataset", "snapshot", "manifest_digest", "system_identifier", "start_position", "pg_version")
    workers = dataset_properties("tyn/workers")
    del workers["referenced"]  # grows with every clone made under it, so it says nothing about the settings
    return {**{k: manifest[k] for k in keys}, "file_sha256": hashlib.sha256(data).hexdigest(),
            "properties": dataset_properties(dataset), "workers": workers}


def prepare(directory, pg_bin, host, seed, sha):
    path = seed_path(seed)
    versions = measured_versions(pg_bin, host)
    fixture_scripts(directory)
    built = release_build(Path(directory), sha, path)
    print(json.dumps({"versions": versions, "build": built, "seed": seed_receipt(path)}))


def prepare_drills(directory, seed, sha):
    path = fixture_directory(directory) / "drill-build"
    path.mkdir(mode=0o700)
    return release_build(path, sha, seed_path(seed), features=("tyn-cli/acceptance-drills",))


def prepare_baseline(directory, binary, digest):
    """Put the designated earlier binary, and only that one, beside the fixture scripts."""
    data = Path(binary).read_bytes()
    if hashlib.sha256(data).hexdigest() != digest:
        raise ValueError("the earlier binary differs from the designated digest")
    fixture_scripts(directory)
    target = fixture_directory(directory) / "tynbase"
    target.write_bytes(data)
    target.chmod(0o700)


def undo_rerun(folder, pg_bin):
    return previous_build(folder, pg_bin, previous=S002_BUILD, due=("K01", "K02", "K15", "all"), not_due={})


def template_times(pg_bin):
    """The losing case: an empty-sized database copied from a template on a running server, to a read-back write."""
    def sql(database, text):
        return checked(Path(pg_bin) / "psql", "-XqAtw", "-v", "ON_ERROR_STOP=1", "-d", database, "-c", text,
                       timeout=30).strip()

    sql("postgres", "CREATE DATABASE tyn_small")
    sql("tyn_small", "CREATE TABLE t AS SELECT 1 AS id, 0 AS status")
    size = int(sql("postgres", "SELECT pg_database_size('tyn_small')"))
    samples = []
    for number in range(1, STARTS + 1):
        begun = time.monotonic_ns()
        sql("postgres", "CREATE DATABASE tyn_copy TEMPLATE tyn_small")
        sql("tyn_copy", f"UPDATE t SET status={number}")
        if sql("tyn_copy", "SELECT status FROM t") != str(number):
            raise ValueError("the template copy lost its control write")
        samples.append(time.monotonic_ns() - begun)
        sql("postgres", "DROP DATABASE tyn_copy")
    print(json.dumps({"database_bytes": size, "fsync": sql("postgres", "SHOW fsync"), "samples_ns": samples}))


def small_template(measured, branch_us):
    """Both sides are timed on the measured host. It records which is faster and judges nothing."""
    samples = measured["samples_ns"]
    if measured["fsync"] != "on" or len(branch_us) != STARTS:
        raise ValueError("the template comparison needs fsync on and every branch start")
    template, branch = ranks(samples)["p95_ns"], sorted(branch_us)[189] * 1000
    return {**measured, "template_p95_ns": template, "branch_p95_ns": branch,
            "faster": "template" if template < branch else "branch",
            "branch_database": "the full seed; no small seed was built"}


def untimed(receipt):
    for name in (*TIMINGS, "client_ready_ns", "submitted_ns"):
        receipt.pop(name, None)


def postgres_run(options):
    """The stock oracle and the undo rerun. It fills no check that the card asks of ZFS."""
    pins = tomllib.loads((ROOT / "versions.toml").read_text())
    try:
        sha = clean_head()
        found = checked(Path(options.pg_bin) / "postgres", "--version").split()[2]
        if (found, platform.python_version()) != (pins["postgresql"]["version"], pins["python"]["version"]):
            raise ValueError("PostgreSQL or Python is not the pin")
    except (OSError, RuntimeError, ValueError, IndexError, subprocess.SubprocessError) as error:
        print(f"accept S003: {error}", file=sys.stderr)
        return EXIT["usage"]
    folder = ROOT / "tests/results/S003" / uuid.uuid4().hex
    folder.mkdir(parents=True)
    result = {"host": "postgres", "scope": "correctness-only", "sha": sha, "zfs_due": ZFS_DUE,
              "versions": {"postgresql": found}, "pending_checks": [ORACLE, UNDONE, BUDGETS],
              "not_measured": NOT_MEASURED}
    states = []
    try:
        oracle = result["stock_oracle"] = stock_oracle(folder / "stock-oracle", options.pg_bin)
        states.append(oracle_state(oracle))
        result["previous_build"] = undo_rerun(folder, options.pg_bin)
        states.append(result["previous_build"]["status"])
        for name, state in zip((ORACLE, UNDONE), states):
            if state == "match":
                result["pending_checks"].remove(name)
        if result["previous_build"]["cases"]["all"] == "match":
            result["pending_checks"].remove(BUDGETS)
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError, SystemExit, KeyboardInterrupt) as error:
        states.append("unfinished")
        result["reason"] = failure_reason(error)
    wrong = "mismatch" in states
    # Correctness stays pending: the ZFS checks above are part of it.
    result.update(status="mismatch" if wrong else "inconclusive" if not result["pending_checks"] else "unfinished",
                  timing="not measured", correctness="mismatch" if wrong else "pending",
                  postgres_checks="mismatch" if wrong else "pending" if result["pending_checks"] else "match")
    write(folder / "cases.json", result)
    seal(folder)
    print(json.dumps({name: result[name] for name in ("status", "correctness", "timing", "postgres_checks", "host")}
                     | {"results": str(folder)}))
    return EXIT[result["status"]]


def correctness_host(remote):
    """The measured host's name in a correctness-only receipt: the form S004 and S005 compare it with."""
    return checked(*remote.command("target/pins/python/bin/python3", "-c", "import os; print(f\"correctness-only-{os.cpu_count()}vcpu-"
                                   "{os.sysconf('SC_PHYS_PAGES') * os.sysconf('SC_PAGE_SIZE') // 2**30}GiB\")")).strip()


def preflight(options, remote):
    """Check the load and measured hosts before timing; return the host facts and the clean revision."""
    facts = options.host_facts.read_text()
    if not facts.strip() or REHEARSAL_MARK in facts or (options.host == "H1" and REDUCED_MARK in facts):
        raise ValueError("host facts do not describe the selected measurement host")
    if options.host in SMALL_HOSTS and (REDUCED_MARK not in facts or not small_host_size(facts, options.host)):
        raise ValueError("a small measured host requires reduced setup and its CPUs and visible RAM")
    seed_path(options.seed)
    sha = clean_head()
    boot_file = Path("/proc/sys/kernel/random/boot_id")
    if not options.correctness_only and boot_file.read_text().strip() == checked(*remote.command("cat", boot_file)).strip():
        raise ValueError("BM-04.a needs a separate load host")
    pins = tomllib.loads((ROOT / "versions.toml").read_text())
    if platform.python_version() != pins["python"]["version"]:
        raise ValueError("use the pinned load-host Python")
    return facts, sha


def record_host_case(remote, receipt):
    attempt = receipt.get("attempt")
    if attempt is not None:
        if not re.fullmatch(r"[0-9a-f]{32}", attempt):
            raise ValueError("invalid drill attempt ID")
        note_attempt(receipt, remote.seen, attempt)
    if receipt["status"] in ("unfinished", "mismatch"):
        raise Stop(receipt["status"], "host correctness drill or branch case did not complete")
    cleanup = receipt.get("cleanup", {})
    if (receipt["status"] not in ("match", "pending") or attempt is None
            or cleanup.get("dataset_present") is not False
            or not (cleanup.get("socket_entries") == 0 or cleanup.get("socket_present") is False)):
        raise ValueError("host case has no confirmed cleanup receipt")


def ranks(samples):
    if len(samples) != STARTS or any(type(value) is not int or value <= 0 for value in samples):
        raise ValueError("BM-04.a needs 200 complete start samples")
    ordered = sorted(samples)
    return {"p95_ns": ordered[189], "lower_ns": ordered[-18], "upper_ns": ordered[-4]}


def note_attempt(receipt, seen, attempt):
    receipt["attempt"] = attempt
    if attempt in seen:
        receipt.update(duplicate_attempt=True, status="mismatch", error="duplicate attempt ID")
        raise Stop("mismatch", "the runner received a duplicate attempt ID")
    seen.add(attempt)


def run_once(remote, directory, script, label, verify=None, inject_crash=False):
    receipt = {"sequence": len(remote.attempts) + 1, "check": label, "status": "unfinished"}
    remote.attempts.append(receipt)
    try:
        with remote.cell(directory, script, verify) as cell:
            event, elapsed = cell.ready()
            attempt = event["attempt"]
            note_attempt(receipt, remote.seen, attempt)
            receipt["client_ready_ns"] = elapsed
            receipt["submitted_ns"] = cell.submitted
            if inject_crash:
                remote.helper("_crash", attempt, event["port"], remote.settings.database, remote.settings.pg_bin)
            if label == "branch_properties":
                receipt["dataset_properties"] = json.loads(remote.helper("_properties", attempt, timeout=12))
            timing = cell.finish(attempt, inject_crash)
            receipt.update(timing)
        observed = json.loads(remote.helper("_evidence", attempt, "verify" if verify else "none"))
        receipt["cleanup"] = observed["cleanup"]
        if observed["cleanup"]["dataset_present"] or observed["cleanup"]["socket_entries"]:
            raise Stop("mismatch", "attempt left a dataset or socket behind")
        receipt["status"] = "match"
        return {"attempt": attempt, "client_ready_ns": elapsed, **timing}, observed["rows"]
    except (OSError, ValueError, RuntimeError, Stop, subprocess.SubprocessError, SystemExit, KeyboardInterrupt) as error:
        receipt["error"] = failure_reason(error)
        if isinstance(error, Stop):
            receipt["status"] = error.status
        if "attempt" not in receipt and "cell" in locals():
            found = re.search(rb"^attempt ([0-9a-f]{32}) dataset ", cell.errors, re.M)
            if found:
                note_attempt(receipt, remote.seen, found[1].decode("ascii"))
        if "attempt" in receipt and "cleanup" not in receipt and not receipt.get("duplicate_attempt"):
            try:
                checked_cleanup = remote.helper("_evidence", receipt["attempt"], "none", timeout=8)
                receipt["cleanup"] = json.loads(checked_cleanup)["cleanup"]
            except (OSError, RuntimeError, ValueError, subprocess.SubprocessError):
                receipt["cleanup"] = "unconfirmed"
        raise
    finally:
        if "cell" in locals():
            receipt["exit_code"] = cell.process.returncode
        if getattr(remote, "untimed", False):
            untimed(receipt)
        write(remote.attempts_path, remote.attempts)


def failure_reason(error):
    if isinstance(error, (TimeoutError, subprocess.TimeoutExpired)):
        return "the runner timed out"
    if isinstance(error, (SystemExit, KeyboardInterrupt)):
        return "the runner was interrupted"
    return str(error)


def timing_result(timing, baseline=None, accepted_baseline=None):
    timing.update(ranks([sample["client_ready_ns"] for sample in timing["samples"]]))
    outcome = ("match" if timing["upper_ns"] <= LIMIT_NS else
               "mismatch" if timing["host"] == "H1" and timing["lower_ns"] > LIMIT_NS else "inconclusive")
    timing.update(absolute_outcome=outcome, status="inconclusive")
    relative = compare(timing, baseline, STARTS, accepted_baseline)
    return "mismatch" if "mismatch" in (outcome, relative) else "inconclusive"


# Branch cases that a later step judges. They stay listed and are never a match.
NOT_DUE = {"K15": "S007", "K16": "S010", "K17": "S011", "K18": "S008", "K20": "S010"}


def two_verdicts(correctness, timing, failed, complete):
    """Correctness from the cases, drills and checks left open; timing from the branch starts."""
    left = [name for name in ("faults_pending", "pending_checks") if correctness[name]]
    left += set(correctness["branch_verdicts_pending"]) - set(NOT_DUE)
    correct = ["mismatch" if failed else "pending" if left or not complete else "match"]
    relative = timing.get("relative_baseline", {}).get("status")
    missed = "mismatch" in (timing.get("absolute_outcome"), relative) and "upper_ns" in timing
    return verdicts(correct, ["mismatch" if missed else "inconclusive"] if timing["samples"] else [])


def oracle_cleanup_complete(oracle):
    teardown = oracle.get("teardown")
    if not isinstance(teardown, dict) or set(teardown) != set(PENDING_CASES):
        return False
    for case, receipts in teardown.items():
        record = json.loads((ROOT / "fixtures/kcases" / f"{case.lower()}.json").read_text())
        if not isinstance(receipts, list) or len(receipts) != len(record["runs"]):
            return False
        for receipt in receipts:
            if (not isinstance(receipt, dict) or receipt.get("status") != "match" or receipt.get("database_present") is not False
                    or receipt.get("roles_remaining") != [] or receipt.get("processes_reaped") is not True
                    or receipt.get("errors") != []):
                return False
    return True


def oracle_state(oracle):
    if oracle.get("status") == "match" and oracle.get("cases") == dict.fromkeys(PENDING_CASES, "match"):
        return "match"
    return "mismatch" if oracle.get("status") == "mismatch" else "unfinished"


def stock_oracle(folder, pg_bin=None):
    """The checker over all cases, on the configured server, or on a new one when pg_bin is given."""
    from accept_s004 import transcript_text
    folder.mkdir(mode=0o700)
    out_path, err_path = folder / "stdout.log", folder / "stderr.log"
    code = EXIT["unfinished"]
    with out_path.open("xb") as output, err_path.open("xb") as errors:
        server = [sys.executable, "-B", "ci/with_postgres.py"] if pg_bin else []
        process = subprocess.Popen([*server, sys.executable, "-B", "tools/oracle/check.py", "all"], cwd=ROOT,
                                   env={**os.environ, "TYN_PG_BIN": str(pg_bin)} if pg_bin else None,
                                   stdin=subprocess.DEVNULL, stdout=output, stderr=errors, start_new_session=True)
        try:
            code = process.wait(timeout=FINISH_TIMEOUT)
        except (OSError, subprocess.SubprocessError, SystemExit, KeyboardInterrupt):
            if process.poll() is None:
                process.terminate()
            try:
                process.wait(timeout=45)
            except (subprocess.TimeoutExpired, SystemExit, KeyboardInterrupt):
                pass
        finally:
            stop_group(process)
    try:
        printed = transcript_text(out_path)
        oracle = json.loads(printed.partition("\n")[2] if pg_bin else printed)  # with_postgres prints one line first
        if not isinstance(oracle, dict):
            oracle = {}
    except (ValueError, TypeError):
        oracle = {}
    oracle["transcript_directory"] = str(folder)
    if not oracle_cleanup_complete(oracle):
        errors = transcript_text(err_path)
        oracle["recovery"] = {"status": "required", "scratch_databases": re.findall(r"^check.py: scratch database (tyn_oracle_[0-9a-f]{12})$", errors, re.M),
                              "action": "Verify the listed scratch databases and roles created in the private transcript, and remove only the leftovers owned by this run."}
        oracle["status"] = "unfinished"
        return oracle
    if code != 0:
        oracle["status"] = "mismatch" if code == EXIT["mismatch"] and oracle.get("status") == "mismatch" else "unfinished"
    return oracle


def main(args):
    helper = args[:1]
    if helper == ["_prepare"]:
        prepare(*args[1:])
        return 0
    if helper == ["_prepare_baseline"]:
        prepare_baseline(*args[1:])
        return 0
    if helper == ["_manifest"]:
        print(seed_receipt(seed_path(args[1]))["file_sha256"])
        return 0
    if helper == ["_cell"]:
        return remote_cell(*args[1:])
    if helper == ["_evidence"]:
        evidence(args[1], args[2] == "verify")
        return 0
    if helper == ["_properties"]:
        print(json.dumps(dataset_properties(recorded_dataset(attempt_path(args[1]), args[1]))))
        return 0
    if helper == ["_template"]:
        template_times(args[1])
        return 0
    if helper == ["_crash"]:
        crash(*args[1:])
        return 0
    if helper == ["_prepare_drills"]:
        print(json.dumps(prepare_drills(*args[1:])))
        return 0
    if helper == ["_supervise"]:
        timeout = int(args[1])
        if not 1 <= timeout <= 660:
            raise ValueError("invalid supervisor deadline")
        return supervise_helper(timeout, *args[2:])
    if helper in (["_drill"], ["_branch_case"]):
        receipt_file, transcript = helper_paths(args)
        receipt = helper_recovery(args)
        # A receipt exists before the measured-host worker starts any cell.
        if not receipt_file.is_file() or not transcript.is_dir():
            raise ValueError("helper lacks its supervisor receipt")
        for sig in (signal.SIGHUP, signal.SIGTERM):
            signal.signal(sig, lambda *_: sys.exit(EXIT["unfinished"]))
        directory, pg_bin, database, seed, label = args[1:]
        try:
            if helper == ["_drill"] and label in REFUSALS:
                from accept_s003_drills import run_refusal
                path = fixture_directory(directory)
                receipt["fault"] = label
                run_refusal(path / "drill-build/tynbase", seed, database, pg_bin, path / "noop.sql", label, receipt)
            elif helper == ["_drill"]:
                from accept_s003_drills import run_drill
                path = fixture_directory(directory)
                receipt["fault"] = label
                run_drill(path / "drill-build/tynbase", seed, database, pg_bin, path / "sync-crash.sql", label, receipt)
            else:
                from accept_s003_cases import run_branch
                receipt["case"] = label
                run_branch(directory, pg_bin, database, seed, label, receipt)
        except (OSError, ValueError, RuntimeError, KeyError, TypeError, subprocess.SubprocessError,
                SystemExit, KeyboardInterrupt) as error:
            receipt.update(status="unfinished", reason=f"measured helper incomplete ({type(error).__name__})")
        atomic_receipt(receipt_file, receipt)
        print(json.dumps(receipt), flush=True)
        return 0
    parser = argparse.ArgumentParser(prog="ci/run accept", allow_abbrev=False)
    parser.add_argument("step", choices=["S003"])
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--host", choices=["H1", *SMALL_HOSTS])
    mode.add_argument("--correctness-only", action="store_true",
                      help="any ZFS host with the pinned versions and dataset settings; no timing")
    mode.add_argument("--postgres", action="store_true", help="the checks that need only PostgreSQL; no ZFS")
    parser.add_argument("--host-facts", type=Path)
    parser.add_argument("--baseline", type=Path, help="sealed BM-04.a paired timing receipt on the same host type")
    parser.add_argument("--accepted-baseline", nargs=2, metavar=("SHA", "BINARY_SHA256"),
                        help="approved reference revision and binary digest for --baseline")
    parser.add_argument("--measured", help="SSH alias of the measured host")
    parser.add_argument("--remote-root")
    parser.add_argument("--pg-bin", default="/usr/lib/postgresql/18/bin")
    parser.add_argument("--seed")
    parser.add_argument("--database", default="tyn_orders")
    options = parser.parse_args(args)
    if options.postgres:
        return postgres_run(options)
    missing = [name for name in ("host_facts", "measured", "remote_root", "seed") if getattr(options, name) is None]
    if missing:
        parser.error("this mode needs " + ", ".join("--" + name.replace("_", "-") for name in missing))
    if options.correctness_only:
        if options.baseline or options.accepted_baseline:
            parser.error("--correctness-only takes no timing baseline")
        options.host = "correctness-only"
    if not re.fullmatch(r"[a-zA-Z0-9_]+", options.database):
        parser.error("--database must be a plain database name")
    if not Path(options.remote_root).is_absolute():
        parser.error("--remote-root must be an absolute path on the measured host")
    remote = Remote(options)
    try:
        if options.correctness_only:
            options.host = correctness_host(remote)
        facts, sha = preflight(options, remote)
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
    remote.attempts_path = cases / "attempts.json"
    correctness = {"host": options.host, "sha": sha, "run_id": run_id,
                   "branch_verdicts_pending": list(PENDING_CASES), "branch_verdicts_not_due": NOT_DUE,
                   "faults_pending": ["manual postmaster restart after acknowledged commit", "cell killed before start"],
                   "fault_drills": [], "branch_verdicts": [], "undo": {"status": "pending"},
                   "startup_refusals": [], "pending_checks": [SUBSTITUTIONS, UNDONE, BUDGETS],
                   "not_measured": NOT_MEASURED}
    samples = []
    timing = {"benchmark": "BM-04.a", "profile": "P1", "host": options.host, "sha": sha,
              "run_id": run_id, "limit_ns": LIMIT_NS, "samples": samples, "status": "unfinished",
              "pending_checks": ["relative baseline", TEMPLATE]}
    status = "unfinished"
    failed = complete = False
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(EXIT["unfinished"]))
    try:
        sized = "" if options.correctness_only else options.host  # empty: pins and dataset settings, no host size
        receipt = json.loads(remote.helper("_prepare", remote_dir, options.pg_bin, sized, options.seed, sha, timeout=660))
        if (receipt["build"]["sha"] != sha or receipt["build"]["profile"] != "release"
                or not re.fullmatch(r"[0-9a-f]{64}", receipt["build"]["binary_sha256"])):
            raise ValueError("invalid measured release build receipt")
        timing.update(receipt, binary_sha256=receipt["build"]["binary_sha256"], load_python=platform.python_version())
        correctness.update(receipt)
        raw = cases / "raw"
        raw.mkdir(mode=0o700)
        oracle = stock_oracle(raw / "stock-oracle")
        correctness["stock_oracle"] = oracle
        if oracle_state(oracle) != "match":
            raise Stop(oracle_state(oracle),
                       "the stock oracle did not complete all cases and verified teardown")
        correctness["stock_oracle"].update(correct=len(PENDING_CASES), false_passes=0)
        _, before = run_once(remote, remote_dir, remote_dir / "noop.sql", "seed_before", remote_dir / "seed.sql")
        _, branch = run_once(remote, remote_dir, "fixtures/kcases/k01.sql", "k01_final_rows", remote_dir / "branch.sql")
        fixture = json.loads((ROOT / "tests/cases/S002/expected.json").read_text())["fixture"]
        if before != [str(fixture["rows"]), fixture["checksum"]] or branch != ["1", *before]:
            raise Stop("mismatch", "K01 branch result or seed checksum differs from the expected fixture")
        correctness["k01_final_rows"] = "match"
        correctness["cycles_completed"] = 0
        for _ in range(CYCLES):
            run_once(remote, remote_dir, "fixtures/kcases/k01.sql", "k01_cycle")
            correctness["cycles_completed"] += 1
            write(cases / "cases.json", correctness)
        _, after = run_once(remote, remote_dir, remote_dir / "noop.sql", "seed_after", remote_dir / "seed.sql")
        if after != before:
            raise Stop("mismatch", "seed changed after 100 branch cycles")
        correctness["seed_checksum"] = "match"
        run_once(remote, remote_dir, remote_dir / "properties.sql", "branch_properties")
        correctness["branch_dataset_properties"] = remote.attempts[-1]["dataset_properties"]
        run_once(remote, remote_dir, remote_dir / "crash.sql", "backend_crash", inject_crash=True)
        correctness["backend_crash"] = "server_restarted"
        correctness["drill_build"] = json.loads(remote.helper("_prepare_drills", remote_dir, options.seed, sha, timeout=660))
        if (correctness["drill_build"]["sha"] != sha
                or correctness["drill_build"].get("features") != ["tyn-cli/acceptance-drills"]):
            raise ValueError("invalid test-only drill build")
        for fault, description in (("before-start", "cell killed before start"),
                                   ("sync-crash", "manual postmaster restart after acknowledged commit")):
            observed = json.loads(remote.helper("_drill", remote_dir, options.pg_bin, options.database,
                                                options.seed, fault, timeout=180))
            correctness["fault_drills"].append(observed)
            record_host_case(remote, observed)
            if observed["status"] == "match":
                correctness["faults_pending"].remove(description)
            write(cases / "cases.json", correctness)
        for fault in REFUSALS:
            observed = json.loads(remote.helper("_drill", remote_dir, options.pg_bin, options.database,
                                                options.seed, fault, timeout=180))
            correctness["startup_refusals"].append(observed)
            record_host_case(remote, observed)
            write(cases / "cases.json", correctness)
        if [observed["status"] for observed in correctness["startup_refusals"]] == ["match"] * len(REFUSALS):
            correctness["pending_checks"].remove(SUBSTITUTIONS)
        baseline = json.loads(remote.helper("_branch_case", remote_dir, options.pg_bin, options.database,
                                            options.seed, "baseline", timeout=550))
        correctness["branch_baseline"] = baseline
        record_host_case(remote, baseline)
        from accept_s004 import CASES as SUPPORTED_BRANCH_CASES
        for label in SUPPORTED_BRANCH_CASES:
            observed = json.loads(remote.helper("_branch_case", remote_dir, options.pg_bin, options.database,
                                                options.seed, label, timeout=550))
            correctness["branch_verdicts"].append(observed)
            record_host_case(remote, observed)
            if observed["status"] == "match":
                correctness["branch_verdicts_pending"].remove(label)
            write(cases / "cases.json", correctness)
        _, after_undo = run_once(remote, remote_dir, remote_dir / "noop.sql", "seed_after_undo", remote_dir / "seed.sql")
        if after_undo != before or remote.helper("_manifest", options.seed).strip() != receipt["seed"]["file_sha256"]:
            raise Stop("mismatch", "seed changed after branch undo")
        if not correctness["faults_pending"]:
            correctness["undo"] = {"status": "match", "seed_checksum_unchanged": True,
                                   "seed_manifest_unchanged": True, "drill_clones_removed": True}
        write(cases / "cases.json", correctness)
        rerun = correctness["previous_build"] = undo_rerun(raw, options.pg_bin)
        if rerun["status"] != "match":
            raise Stop(rerun["status"], "the previous build did not pass after undo")
        correctness["pending_checks"].remove(UNDONE)
        correctness["pending_checks"].remove(BUDGETS)
        write(cases / "cases.json", correctness)
        complete = True  # every correctness part ran; what follows is timing
        for sequence in range(1, 1 if options.correctness_only else STARTS + 1):
            sample = {"sequence": sequence, "status": "unfinished"}
            samples.append(sample)
            try:
                observed, _ = run_once(remote, remote_dir, remote_dir / "noop.sql", "bm04a")
                sample.update(observed, status="match")
            finally:
                sample["attempt_receipt"] = len(remote.attempts)
                write(bench / "run.json", timing)
        if not options.correctness_only:
            command = remote.command("env", f"TYN_PG_BIN={options.pg_bin}", "TYN_PG_OPTIONS=-c fsync=on",
                                     "target/pins/python/bin/python3", "-B", "ci/with_postgres.py",
                                     "target/pins/python/bin/python3", "-B", "ci/accept_s003.py", "_template", options.pg_bin)
            measured = json.loads(checked(*command, timeout=900).strip().splitlines()[-1])
            timing["small_template"] = small_template(measured, [sample["submission_to_ready_us"] for sample in samples])
            timing["pending_checks"].remove(TEMPLATE)
        if remote.helper("_manifest", options.seed).strip() != receipt["seed"]["file_sha256"]:
            raise Stop("mismatch", "the seed manifest changed during the run")
        if options.correctness_only:
            status, correctness["reason"] = "inconclusive", "no timing on a correctness-only host"
            timing["status"] = status
        else:
            status = timing_result(timing, options.baseline, options.accepted_baseline)
    except Stop as error:
        status = error.status
        failed = status == "mismatch"
        correctness["reason"] = str(error)
    except (OSError, RuntimeError, ValueError, KeyError, TypeError, subprocess.SubprocessError, SystemExit, KeyboardInterrupt) as error:
        correctness["reason"] = failure_reason(error)
    finally:
        judged = two_verdicts(correctness, timing, failed, complete)
        correctness.update(status=status, **judged)
        timing.update(judged)
        write(remote.attempts_path, remote.attempts)
        write(cases / "cases.json", correctness)
        write(bench / "run.json", timing)
        seal(cases)
        seal(bench)
    print(json.dumps({"status": status, **judged, "host": options.host, "tests": str(cases), "benchmark": str(bench)}))
    return EXIT[status]


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
