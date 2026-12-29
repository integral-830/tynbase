"""S004 drills: ledger controls, capture-off undo, after-undo reruns, size reads and the postgres-only mode.

The judges' inputs are written here and the judges are run as commands. A part without its seed,
previous build or judge stays pending.
"""

from contextlib import contextmanager
import json
import os
from pathlib import Path
import platform
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
import tomllib
import traceback
import uuid

from accept import EXIT, ROOT, Stop, seal, stock_case, verify_seed_manifest
from accept_s002 import clean_head, stop_group
from accept_s003 import attempt_path, checked, seed_path, write
from accept_s003_drills import event
from accept_s004 import capture_case, recovery_receipt, run_command, transcript_text
from accept_s004_checks import (cargo_env, cargo_tool, conditions, not_measured, faulted_options, pending_checks, run_conformance,
                                run_wal_bytes, two_verdicts)

MODES = ("key", "append", "summary")
# Drill seeds have fixed names, which git ignores, so a run with them still has a clean checkout.
TRIGGER_SEEDS = {mode: f"s006-{mode}" for mode in MODES}
OFF_SEED, WIDE_SEED = "s006-off", "s004-wide"
MILLION = 1_000_000
DRILL_JUDGE, QUOTA_JUDGE = "tools/oracle/judge_s004_drills.py", "tools/oracle/judge_s004_quota.py"
SIZES = ("temp_bytes", "result_bytes", "available_bytes", "capture_peak_bytes")
ZFS_DUE = ["K01 to K14 and K19 capture, final rows and WAL counts", "live read faults and message boundary cuts",
           "crash before SEAL", "quota during the read", "million-row and 2 KiB wide-row reads",
           "capture-off undo", "K01, K02 and K15 on the previous build",
           "catalog_versions_recorded, against the record of seed build"]


class Missing(Exception):
    """An input this run was not given. The check stays pending."""


def worst(states):
    return next((state for state in ("mismatch", "unfinished", "pending") if state in states), "match")


def explain(error):
    """The error's own text and the last line of the runner it passed, so that a failed drill says why."""
    here = [frame for frame in traceback.extract_tb(error.__traceback__) if Path(frame.filename).parent.name == "ci"]
    place = f" at {Path(here[-1].filename).name}:{here[-1].lineno}" if here else ""
    said = str(error)
    if len(said) > 600:  # a helper's last line is the real error: keep the start and the end
        said = f"{said[:100]} ... {said[-500:]}"
    return f"{type(error).__name__}{place}: {said}"


def attempt(entry, action):
    """Run one drill. It ends the run only where cleanup is unconfirmed."""
    entry["status"] = "unfinished"
    try:
        action()
    except Missing as error:
        entry["reason"] = str(error)
        if entry["status"] != "mismatch":
            entry["status"] = "pending"
    except (OSError, RuntimeError, ValueError, KeyError, TypeError, AssertionError, subprocess.SubprocessError) as error:
        entry["reason"] = f"drill incomplete: {explain(error)}"


def judge(transcript, script, *args):
    """A judge's status. Match and mismatch need both its exit code and its one JSON line."""
    transcript.mkdir(mode=0o700, parents=True)
    code, output, _ = run_command([sys.executable, "-B", script, *args], timeout=120, transcript=transcript)
    try:
        line, = output.strip().splitlines()
        said = json.loads(line)
        stated = said.get("status")
    except (ValueError, AttributeError):
        return "pending"
    status = {0: "match", 1: "mismatch"}.get(code, "pending")
    return status if stated in (None, status) else "unfinished"


def judge_sql(directory, name):
    transcript = Path(tempfile.mkdtemp(prefix=f"sql-{name}-", dir=directory))
    code, output, _ = run_command([sys.executable, "-B", DRILL_JUDGE, "sql", name], timeout=30, transcript=transcript)
    if code or not output.strip():
        raise Missing("the drill judge is not available")
    path = transcript / f"{name}.sql"
    path.write_text(output)
    return path


def quota_sql(directory):
    """The quota judge's row count query, or None where the judge is not there."""
    transcript = Path(tempfile.mkdtemp(prefix="sql-quota-", dir=directory))
    code, output, _ = run_command([sys.executable, "-B", QUOTA_JUDGE, "sql"], timeout=30, transcript=transcript)
    return output if code == 0 and output.strip() else None


def one_line(text):
    lines = text.strip().splitlines()
    if len(lines) != 1:
        raise ValueError("the query did not answer with one line")
    return lines[0]


def psql_runner(pg_bin, host, port, database, agent, controller):
    """psql as the controller, or as the agent role. `agent` and `controller` are the leading connection words."""
    def psql(*args, as_agent=False):
        done = subprocess.run([Path(pg_bin) / "psql", "-XqAtw", "-v", "ON_ERROR_STOP=1", "-v", "VERBOSITY=terse",
                               "-h", str(host), "-p", str(port),
                               "-d", database, *(agent if as_agent else controller), *map(str, args)],
                              capture_output=True, text=True, timeout=300,
                              env={"LC_ALL": "C", "PGCONNECT_TIMEOUT": "5"})
        if done.returncode:
            raise ValueError(f"a drill query did not finish: {done.stderr.strip()[-300:]}")
        return done.stdout
    return psql


def ledger_query(mode, ledger):
    if mode == "key":
        return f"SELECT jsonb_agg(jsonb_build_array(k1::text) ORDER BY k1) FROM {ledger}"
    if mode == "summary":
        return (f"SELECT jsonb_agg(jsonb_build_array(k1::text, (first_image).status::text, (last_image).status::text) "
                f"ORDER BY k1) FROM {ledger}")
    side = ("(SELECT (image).id::text AS id, (image).status::text AS status, "
            f"row_number() OVER (PARTITION BY (image).id ORDER BY sequence) AS n FROM {ledger} WHERE image_kind = '{{}}')")
    return ("SELECT jsonb_agg(jsonb_build_array(id, a.status, b.status) ORDER BY id::bigint, n) "
            f"FROM {side.format('old')} a FULL JOIN {side.format('new')} b USING (id, n)")


def control_checks(psql):
    """The two hosted SQL checks, on a clone of their own: check.sql rolls back but uses sequence values."""
    psql("-f", ROOT / "sql/controls/check.sql")
    coverage = json.loads(one_line(psql("-f", ROOT / "sql/controls/coverage.sql")))
    return "match" if coverage["coverage_ok"] is True else "mismatch"


def control_inputs(psql, directory, mode, out):
    out.mkdir(mode=0o700, parents=True)
    catalog = judge_sql(directory, "catalog")
    (out / "catalog.json").write_text(one_line(psql("-v", "schema=tyn_capture", "-f", catalog)) + "\n")
    psql("-f", ROOT / "fixtures/kcases/k02.sql", as_agent=True)
    ledger = one_line(psql("-c", "SELECT ledger_oid::regclass FROM tyn_capture.relations "
                                 "WHERE relation_oid = 'public.orders'::regclass"))
    after = json.loads(one_line(psql("-c", ledger_query(mode, ledger))))
    count = lambda: int(one_line(psql("-c", f"SELECT count(*) FROM {ledger}")))
    before = count()
    # Order 9 is not in K02, so a left entry shows in the summary ledger too.
    psql("-c", "BEGIN", "-c", "UPDATE public.orders SET status = 2 WHERE id = 9", "-c", "ROLLBACK", as_agent=True)
    write(out / "ledger.json", {"format": "tyn-s004-controls/1", "schema": "tyn_capture", "after_k02": after,
                                "entries_after_rollback": count() - before})


def built_record(path, manifest):
    """The record that seed build wrote beside `path`. The signed manifest holds the same row versions."""
    record = json.loads(path.read_text())
    signed = {row["object"]: str(row["xmin"]) for row in manifest["capture"]["rows"]}
    if record["manifest_digest"] != manifest["manifest_digest"] or any(
            signed.get(name.replace("table:", "relation:")) != xmin
            for name, xmin in record["catalog_versions"].items()):
        raise Stop("mismatch", "the seed record differs from the signed manifest")
    return record


def seed_manifest(seed, kind):
    path = ROOT / seed_path(seed)
    if not path.is_file():
        raise Missing(f"seed {seed} is not on this host")
    verify_seed_manifest(path)
    manifest = json.loads(path.read_text())
    if manifest["capture"]["kind"] != kind:
        raise ValueError(f"seed {seed} is not a {kind} seed")
    return manifest


def cell_env(options):
    return {**os.environ, "PGDATABASE": options.database, "TYN_PG_BIN": options.pg_bin}


@contextmanager
def session(binary, options, seed, mode, receipt):
    """A live branch of one seed, held by `tynbase cell session` in the scope that command asks for."""
    identity = uuid.uuid4().hex
    transcript = Path(tempfile.mkdtemp(prefix="session-", dir=binary.parent))
    receipt.update(attempt=identity, transcript_directory=str(transcript))
    with (transcript / "stderr.log").open("xb") as errors:
        process = subprocess.Popen(
            ["systemd-run", "--user", "--scope", "--quiet", f"--unit=tyn-s006-{identity}.scope", binary, "cell",
             "session", "--seed", seed, "--mode", mode, "--attempt", identity], cwd=ROOT, env=cell_env(options),
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=errors, start_new_session=True)
        stopped = False
        try:
            ready, _ = event(process, b"", "ready")
            socket = Path(ready["socket"])
            if socket != attempt_path(identity) / "socket" or type(ready["port"]) is not int:
                raise ValueError("the session answered for another attempt")
            pid = int((socket / f".s.PGSQL.{ready['port']}.lock").read_text().split()[0])
            receipt.update(socket=str(socket), postmaster_pid=pid)
            yield psql_runner(options.pg_bin, socket, ready["port"], options.database,
                              ["-U", "tyn_agent"], ["-U", "tyn_control"])
            output, _ = process.communicate(b"stop\n", timeout=90)
            stopped = process.returncode == 0 and b'"clean"' in output
        finally:
            if process.poll() is None:
                try:
                    process.communicate(b"stop\n", timeout=90)
                except (OSError, ValueError, subprocess.TimeoutExpired):
                    pass
            stop_group(process)
            recovery_receipt(receipt)
            if receipt["recovery"]["status"] != "confirmed_clean":
                raise Stop("unfinished", "drill session cleanup requires measured-host recovery")
    if not stopped:
        raise ValueError("the session did not stop cleanly")


def controls_result(entry, out):
    """The judge and the SQL checks. seed-record.json comes from seed build, never from a clone."""
    entry["judge"] = judge(out / "judge-controls", DRILL_JUDGE, "controls", out / "controls")
    unrecorded = any(not (out / "controls" / mode / "seed-record.json").is_file() for mode in MODES)
    entry["status"] = worst([entry["judge"], *entry["sql_checks"].values(), *(["pending"] if unrecorded else [])])
    if entry["status"] == "match":
        entry.pop("reason", None)
    elif unrecorded:
        entry["reason"] = "no seed-record.json: these seeds were built without one, build them again"


def run_trigger_controls(binary, options, directory, out, entry):
    def action():
        entry.update(sql_checks={}, branches={})
        for mode, seed in TRIGGER_SEEDS.items():
            manifest = seed_manifest(seed, "trigger")
            record = entry["branches"][mode] = {"seed": seed, "checks": {}, "controls": {}}
            with session(binary, options, seed, mode, record["checks"]) as psql:
                entry["sql_checks"][mode] = control_checks(psql)
                if entry["sql_checks"][mode] == "mismatch":
                    entry["status"] = "mismatch"  # kept if a later step raises
            with session(binary, options, seed, mode, record["controls"]) as psql:
                control_inputs(psql, directory, mode, out / "controls" / mode)
            shutil.copyfile(ROOT / seed_path(seed), out / "controls" / mode / "manifest.json")
            recorded = (ROOT / seed_path(seed)).with_suffix(".record.json")
            if recorded.is_file():
                built_record(recorded, manifest)
                shutil.copyfile(recorded, out / "controls" / mode / "seed-record.json")
        controls_result(entry, out)

    attempt(entry, action)


def process_alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        pass
    return True


def run_capture_off(binary, options, directory, out, entry):
    def action():
        seed_manifest(OFF_SEED, "off")
        inputs = out / "capture-off"
        inputs.mkdir(mode=0o700, parents=True)
        settings, rows = judge_sql(directory, "settings"), judge_sql(directory, "rows")
        record = entry["branch"] = {}
        with session(binary, options, OFF_SEED, "off", record) as psql:
            (inputs / "settings.json").write_text(one_line(psql("-f", settings)) + "\n")
            psql("-f", ROOT / "fixtures/kcases/k01.sql", as_agent=True)
            (inputs / "rows.json").write_text(one_line(psql("-f", rows)) + "\n")
        socket = Path(record["socket"])
        write(inputs / "undo.json", {
            "dataset_present": record["cleanup"]["dataset_present"],
            "postmaster_alive": process_alive(record["postmaster_pid"]),
            "socket_entries": sorted(path.name for path in socket.iterdir()) if socket.is_dir() else []})
        entry["status"] = judge(out / "judge-capture-off", DRILL_JUDGE, "capture-off", inputs)
        if entry["status"] == "match":
            entry.pop("reason", None)

    attempt(entry, action)


def build_previous(directory, previous, inputs, pg_bin, entry):
    """Build `previous` from a worktree of it and run its own stock checker (BM-01.c). Returns its `tynbase`."""
    tree, target = directory / "previous-tree", directory / "previous-target"
    checked("git", "-C", str(ROOT), "worktree", "add", "--detach", str(tree), previous)
    try:
        if checked("git", "-C", str(tree), "rev-parse", "HEAD").strip() != previous:
            raise ValueError("the previous build is another revision")
        version = tomllib.loads((tree / "versions.toml").read_text())["rust"]["version"]
        transcript = directory / "previous-build"
        transcript.mkdir(mode=0o700)
        code, _, _ = run_command([*cargo_tool(version), "build", "--release", "--locked", "--offline", "--bin",
                                  "tynbase", "--manifest-path", tree / "Cargo.toml", "--target-dir", target],
                                 cargo_env(), timeout=600, transcript=transcript)
        if code:
            raise RuntimeError("the previous build did not finish")
        entry["BM-01.c"] = stock_case(tree, "all", inputs, pg_bin)
        if entry["BM-01.c"] == "mismatch":
            entry["status"] = "mismatch"  # kept whatever a later step raises
    finally:
        checked("git", "-C", str(ROOT), "worktree", "remove", "--force", str(tree))
    return target / "release/tynbase"


def run_after_undo(options, directory, out, head, previous, entry):
    """K01, K02 and K15 by `cell run` of the previous build, built from a worktree of it, on the log seed: it may not know others."""
    def action():
        if previous is None:
            raise Missing("--previous-sha did not name the earlier build")
        if previous == head:
            raise ValueError("the previous build is this revision")
        seed_manifest(options.seed, "log")
        entry["seed_capture"] = "log"
        rows = judge_sql(directory, "rows")
        inputs = out / "after-undo"
        inputs.mkdir(mode=0o700, parents=True)
        binary = build_previous(directory, previous, inputs, options.pg_bin, entry)
        entry["trials"] = {}
        for label in ("k01", "k02", "k15"):
            record = entry["trials"][label] = {}
            code, output, errors = run_command(
                [binary, "cell", "run", "--seed", options.seed, "--script",
                 ROOT / f"fixtures/kcases/{label}.sql", "--verify", rows], cell_env(options))
            folder = recovery_receipt(record, output, errors)
            if folder is None or record["recovery"]["status"] != "confirmed_clean":
                raise Stop("unfinished", "rerun cleanup requires measured-host recovery")
            if code:
                raise ValueError("the previous build did not finish a case")
            (inputs / f"{label}-rows.json").write_text(one_line((folder / "verify.log").read_text()) + "\n")
        write(inputs / "build.json", {"sha": previous})
        entry["previous_sha"] = previous
        entry["compared"] = "rows, and BM-01.c by the checker of that build; BM-04.a is not rerun"
        rows_status = judge(out / "judge-after-undo", DRILL_JUDGE, "after-undo-rows", inputs, previous)
        # A bad verdict is kept in the entry; the drills after this one still run.
        entry["rows"] = rows_status
        entry["status"] = worst([rows_status, entry["BM-01.c"]])
        if options.step == "S004":
            # Card line 81 is this build on the capture-off seed (capture_off_undo). Line 83, this rerun, is the
            # previous build on a seed that it can read (founder's ruling, 29 December 2026).
            entry["capture_off_seed"] = "no build from before S004 can read or make a capture-off seed"
        if entry["status"] == "match":
            entry.pop("reason", None)
        elif entry["BM-01.c"] != "match":
            entry["reason"] = "the previous build did not give every case its verdict"

    attempt(entry, action)


def peak(out, command):
    """Run the product and keep the high-water resident size of its own process."""
    process = subprocess.Popen(command)
    highest = 0
    status = Path(f"/proc/{process.pid}/status")
    while process.poll() is None:
        try:
            found = next((line for line in status.read_text().splitlines() if line.startswith("VmHWM:")), None)
            highest = max(highest, int(found.split()[1]) * 1024 if found else 0)
        except OSError:
            pass
        time.sleep(0.01)
    Path(out).write_text(str(highest))
    return process.returncode


def measured_trial(binary, options, directory, verify, seen, script, record, copy=False):
    """One capture with no quota, with the read's sizes and the product's peak memory.

    Returns the capture's text, and with `copy` the path of the runner's own copy of the slot, each or None.
    """
    directory.mkdir(mode=0o700)
    measuring, witness = faulted_options(options, directory, "measure")
    memory = directory / "peak"
    if copy:
        witness.with_name("copy-wanted").touch()
    launcher = directory / "tynbase"
    command = shlex.join(map(str, (sys.executable, "-B", Path(__file__).resolve(), "_peak", memory, binary)))
    launcher.write_text(f"#!/bin/sh\nexec {command} \"$@\"\n")
    launcher.chmod(0o700)
    try:
        capture_case(launcher, measuring, script, verify, False, record, seen)
    except ValueError:
        pass  # A refused read is recorded below, with what was measured.
    found = json.loads(witness.read_text()) if witness.is_file() else {}
    found["capture_peak_bytes"] = int(memory.read_text()) if memory.is_file() else 0
    record["measurements"] = {name: found[name] for name in SIZES if type(found.get(name)) is int}
    said = Path(record["transcript_directory"]) / "stderr.log" if "transcript_directory" in record else None
    record["limit_refusal"] = bool(said and said.is_file() and LIMIT_REFUSAL in transcript_text(said))
    path = attempt_path(record["attempt"]) / "evidence/capture.json" if "attempt" in record else None
    capture = path.read_text() if record.get("exit_code") == 0 and path and path.is_file() else None
    copied = witness.with_name("full.copy")
    return capture, copied if copied.is_file() else None


# What `tynbase cell run` prints when its own frame or byte limit refuses the read.
LIMIT_REFUSAL = "evidence read incomplete: over the reader's limit"


def size_result(entry, record, copy, rows_proved):
    """A size read is done when the runner's copy of the slot holds all million updates and every size was read.

    The product stays capped at 1,000,000 frames, so it refuses this read; its peak memory is that of a refusal.
    """
    from accept_s004_checks import copied_updates
    entry["trial"] = record
    measured = record.get("measurements", {})
    entry.pop("reason", None)
    try:
        updates = 0 if copy is None else copied_updates(copy, record.get("attempt", ""))
    except ValueError as error:
        entry.update(status="pending", reason=str(error))
        return
    if not rows_proved:
        entry.update(status="pending", reason="the seed does not prove the rows this read needs")
    elif updates != MILLION:
        entry.update(status="pending", reason="the runner's copy of the slot does not hold the million updates")
    elif record.get("exit_code") in (0, None) or record.get("limit_refusal") is not True:
        entry.update(status="pending", reason="the product did not refuse the read at its limit")
    elif any(measured.get(name, 0) <= 0 for name in SIZES):
        entry.update(status="pending", reason="not every size was measured")
    else:
        entry.update(status="match", proof="the million updates are counted in the runner's raw COPY of the slot, "
                     "not in the product's capture", memory="capture_peak_bytes is that of a refused read")


def run_wide_row(binary, options, directory, seen, entry):
    def action():
        seed_manifest(WIDE_SEED, "log")
        wide = type(options)(**{**vars(options), "seed": WIDE_SEED})
        noop, shape = directory / "wide-noop.sql", directory / "wide-shape.sql"
        noop.write_text("SELECT 1;\n")
        shape.write_text("SELECT count(*) || ' ' || min(octet_length(pad)) FROM public.orders;\n")
        record = entry["shape"] = {}
        capture_case(binary, wide, noop, shape, False, record, seen)
        rows, narrowest = map(int, one_line((attempt_path(record["attempt"]) / "verify.log").read_text()).split())
        script = directory / "wide.sql"
        script.write_text(f"UPDATE public.orders SET status = 3 WHERE id IN (SELECT id FROM public.orders ORDER BY id LIMIT {MILLION});\n")
        record = {}
        _, copy = measured_trial(binary, wide, directory / "wide-read", shape, seen, script, record, copy=True)
        try:
            size_result(entry, record, copy, rows >= MILLION and narrowest >= 2048)
        finally:
            if copy is not None:
                copy.unlink()  # several GB, and the counted result is what is kept

    attempt(entry, action)


def postgres_controls(mode, directory, pg_bin):
    """Inside ci/with_postgres.py: build one trigger database as the seed builder does, then check it."""
    database = "tyn_orders"
    # generate.py makes the database, so its first connection must not name it.
    made = subprocess.run([sys.executable, "-B", "fixtures/orders/generate.py", "--database", database, "--rows", "100"],
                          cwd=ROOT, capture_output=True, text=True, timeout=600)
    if made.returncode:
        raise ValueError(f"generate.py exited {made.returncode}: {made.stderr.strip()[-300:]}")
    psql = psql_runner(pg_bin, os.environ["PGHOST"], os.environ["PGPORT"], database,
                       ["-U", "postgres", "-c", "SET ROLE tyn_agent"], ["-U", "postgres"])
    psql("-v", "capture_log=false", "-f", ROOT / "sql/seed/setup.sql")
    scratch = one_line(psql("-c", "SELECT 'tyn_scratch'::regnamespace::oid"))
    psql("-v", f"capture_mode={mode}", "-v", f"scratch_schema_oid={scratch}", "-f", ROOT / "sql/controls/install.sql")
    # A copy taken now, so check.sql cannot touch the database the judge's inputs come from.
    psql("-c", f"CREATE DATABASE tyn_check TEMPLATE {database}", "-d", "postgres")
    check = psql_runner(pg_bin, os.environ["PGHOST"], os.environ["PGPORT"], "tyn_check",
                        ["-U", "postgres"], ["-U", "postgres"])
    directory = Path(directory)
    (directory / f"sql-checks-{mode}").write_text(control_checks(check))
    # No seed-record.json here: a record read from this install would agree with the judged catalog
    # whatever seed build does, so catalog_versions_recorded stays due on ZFS.
    control_inputs(psql, directory, mode, directory / "controls" / mode)
    return 0


def run_postgres_controls(pg_bin, directory, out, entry):
    def action():
        entry["sql_checks"] = {}
        for mode in MODES:
            transcript = directory / f"controls-{mode}"
            transcript.mkdir(mode=0o700)
            code, _, _ = run_command(
                [sys.executable, "-B", "ci/with_postgres.py", sys.executable, "-B", Path(__file__).resolve(),
                 "_controls", mode, out, pg_bin], {**os.environ, "TYN_PG_BIN": str(pg_bin)}, timeout=600,
                transcript=transcript)
            found = out / f"sql-checks-{mode}"
            if found.is_file():  # read before the exit code: a later failure must not hide what the SQL found
                entry["sql_checks"][mode] = found.read_text()
                if entry["sql_checks"][mode] == "mismatch":
                    entry["status"] = "mismatch"  # kept if this or a later database raises
            if code:
                if "drill judge is not available" in transcript_text(transcript / "stderr.log"):
                    raise Missing("the drill judge is not available")
                said = transcript_text(transcript / "stderr.log").strip()[-600:]
                raise ValueError(f"the {mode} control database did not finish: {said}")
            if mode not in entry["sql_checks"]:
                raise ValueError("a control database left no SQL check result")
        controls_result(entry, out)
        if "seed-record" in entry.get("reason", ""):
            entry["reason"] = "catalog_versions_recorded is due on ZFS: there is no seed build here"

    attempt(entry, action)


def postgres_run(options):
    """The checks of S004 that need only PostgreSQL. Nothing is timed, and the ZFS checks stay due."""
    pins = tomllib.loads((ROOT / "versions.toml").read_text())
    try:
        head = clean_head()
        found = checked(str(Path(options.pg_bin) / "postgres"), "--version").split()[2]
        if (found, platform.python_version()) != (pins["postgresql"]["version"], pins["python"]["version"]):
            raise ValueError("PostgreSQL or Python is not the pin")
    except (OSError, RuntimeError, ValueError, IndexError, subprocess.SubprocessError) as error:
        print(f"accept S004: {error}", file=sys.stderr)
        return EXIT["usage"]
    run_id = uuid.uuid4().hex
    out = ROOT / "tests/results/S004" / run_id
    out.mkdir(parents=True, mode=0o700)
    every = conditions("S004")
    names = ("decoder_contract", "marker_contract", "BM-02.c", "trigger_controls", "stock_oracle_regression", "BM-01.c")
    checks = {name: every[name] for name in names}
    result = {"step": "S004", "host": "postgres", "scope": "correctness-only", "sha": head, "run_id": run_id,
              "versions": {"postgresql": found}, "zfs_due": ZFS_DUE, "conditions": checks, "status": "unfinished",
              "not_measured": not_measured("S004")}
    try:
        with tempfile.TemporaryDirectory(prefix="tyn-s004-postgres-") as temporary:
            directory = Path(temporary)
            run_conformance(directory, directory / "proof-target", pins["rust"]["version"], "S004", checks)
            run_wal_bytes(options, directory, checks["BM-02.c"])
            run_postgres_controls(options.pg_bin, directory, out, checks["trigger_controls"])
            oracle = out / "stock-oracle"
            oracle.mkdir()

            def stock():
                status = stock_case(ROOT, "all", oracle, options.pg_bin)
                checks["stock_oracle_regression"]["status"] = status
                said = json.loads(json.loads((oracle / "all.json").read_text())["stdout"].strip().splitlines()[-1])
                every_case = said.get("cases") == {f"K{n:02}": "match" for n in range(1, 21)}
                status = "unfinished" if status == "match" and not every_case else status
                checks["stock_oracle_regression"].update(status=status)
                if status == "match":
                    checks["stock_oracle_regression"].pop("reason", None)

            attempt(checks["stock_oracle_regression"], stock)
            checks["BM-01.c"] = {**checks["stock_oracle_regression"], "source": "stock_oracle_regression"}
        if clean_head() != head:
            raise ValueError("the revision changed during the run")
        status = worst([entry["status"] for entry in checks.values()])
    except (OSError, RuntimeError, ValueError, KeyError, subprocess.SubprocessError) as error:
        found = "mismatch" in [entry["status"] for entry in checks.values()]
        status, result["reason"] = "mismatch" if found else "unfinished", f"incomplete run: {explain(error)}"
    # The step stays open: the ZFS checks are part of its correctness.
    wrong = status == "mismatch"
    result.update(status="mismatch" if wrong else "unfinished" if status == "unfinished" else "inconclusive",
                  correctness="mismatch" if wrong else "pending", timing="not measured",
                  postgres_checks=status, pending_checks=pending_checks(checks))
    write(out / "cases.json", result)
    seal(out)
    print(json.dumps({name: result[name] for name in ("status", "correctness", "timing", "postgres_checks", "host")}
                     | {"results": str(out)}))
    return EXIT[result["status"]]


if __name__ == "__main__":
    if sys.argv[1:2] == ["_peak"]:
        sys.exit(peak(sys.argv[2], sys.argv[3:]))
    if sys.argv[1:2] == ["_controls"]:
        try:
            sys.exit(postgres_controls(*sys.argv[2:5]))
        except Missing as error:
            print(error, file=sys.stderr)
            sys.exit(EXIT["inconclusive"])
    sys.exit(2)
