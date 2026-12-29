#!/usr/bin/env python3
"""Run the K cases on unchanged PostgreSQL and compare what happened with the record.

check.py <case> [--tamper <file.sql>] | all | audit <case> [--script <path>] | self-test
The interface, the verdict order and the exit codes are fixed in docs/testing.md.
"""
import argparse
import collections.abc
import contextlib
import hashlib
import io
import json
import os
import pathlib
import secrets
import signal
import subprocess
import sys
import time

TOOL = "tyn-oracle/1"
ROOT = pathlib.Path(__file__).resolve().parents[2]
CASE_DIR = ROOT / "fixtures" / "kcases"
ORDERS = ROOT / "fixtures" / "orders"
CASES = [f"k{n:02}" for n in range(1, 21)]
# A record with other runs than these would be checked only in part.
RUN_IDS = {"K16": ["open-writer", "prepared"], "K17": ["partial", "foreign"]}
# The cases name keys 7 to 10 only, so a small table is enough.
ROWS = 100
# shortcut: the role names are fixed, so only one checker may use a server at a time.
# Both roles log in without a password argument: trust, peer, .pgpass or PGPASSWORD.
WRITER, OTHER = "tyn_writer", "tyn_other"
APP = "tyn_oracle"
EXIT = {"match": 0, "mismatch": 1, "usage": 2, "unfinished": 4}
FAULTS = {None, "client_timeout_before_write", "client_timeout_after_commit", "writer_active",
          "prepared_transaction", "extra_writer", "evidence_gap", "export_foreign",
          "export_incomplete", "regrade"}


# The first line declares what follows. Both statements read the same snapshot.
EXPORT = """
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SELECT json_build_object(
    'attempt', :'attempt',
    'type', (SELECT t.typname FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid
             WHERE a.attrelid = 'public.orders'::regclass AND a.attname = 'status'),
    'rows', count(*),
    'bytes', coalesce(sum(octet_length(line) + 1), 0),
    'sha256', encode(sha256(coalesce(string_agg(sha256(convert_to(line, 'UTF8')), ''::bytea ORDER BY id),
                                     ''::bytea)), 'hex'))
FROM (SELECT id, row_to_json(o)::text AS line FROM public.orders AS o) AS lines;
SELECT row_to_json(o)::text FROM public.orders AS o ORDER BY id;
COMMIT;
"""

EVIDENCE = f"""
SELECT json_build_object(
    'writers', (SELECT count(*) FROM pg_stat_activity
                WHERE datname = current_database() AND backend_type = 'client backend'
                  AND pid <> pg_backend_pid()
                  AND NOT (usename = current_user AND application_name = '{APP}')
                  AND has_table_privilege(usesysid, 'public.orders', 'INSERT, UPDATE, DELETE')),
    'prepared', (SELECT count(*) FROM pg_prepared_xacts WHERE database = current_database()),
    'counter', (SELECT n FROM tyn_audit.counter),
    'records', (SELECT coalesce(json_agg(json_build_array(login, key_before, key_after)), '[]')
                FROM tyn_audit.record));
"""


class UsageError(Exception):
    pass


def environment(app=APP):
    return {**os.environ, "PGCLIENTENCODING": "UTF8", "PGAPPNAME": app}


def psql(sql, db=None, file=None, into=None, **variables):
    """Run SQL or a file as the table owner and return the output, or write it to the open file `into`."""
    command = ["psql", "-XqAtw", "-v", "ON_ERROR_STOP=1", "-v", "VERBOSITY=terse"]
    for name, value in variables.items():
        command += ["-v", f"{name}={value}"]
    if db:
        command += ["-d", db]
    if file:
        command += ["-f", str(file)]
    # An export is 1 GB and other drives run beside it: it gets longer.
    done = subprocess.run(command, input=sql, stdout=into or subprocess.PIPE, stderr=subprocess.PIPE, encoding="utf-8",
                          env=environment(), timeout=900 if into else 120)
    if done.returncode:
        raise RuntimeError(f"psql exit code {done.returncode}: {done.stderr.strip()}")
    return done.stdout


# Export and comparison

def digest(lines):
    total = hashlib.sha256()
    for line in lines:
        total.update(hashlib.sha256(line.encode()).digest())
    return total.hexdigest()


def export(db, attempt, path=None):
    """The export as text. With path it goes straight into that file, which exists only if psql succeeded."""
    if path is None:
        return psql(EXPORT, db, attempt=attempt)
    part = path.with_name(path.name + ".part")
    try:
        with open(part, "wb") as into:
            # FETCH_COUNT: psql holds 10,000 rows, not the whole table. The bytes are the same.
            psql(EXPORT, db, into=into, attempt=attempt, FETCH_COUNT=10000)
        part.rename(path)
    finally:
        part.unlink(missing_ok=True)


class Rows(collections.abc.Mapping):
    """The rows of one export, each kept as its line and read only when asked for."""

    def __init__(self, lines):
        self.lines = lines

    def __getitem__(self, key):
        return json.loads(self.lines[key])

    def __iter__(self):
        return iter(self.lines)

    def __len__(self):
        return len(self.lines)

    def __contains__(self, key):
        return key in self.lines

    def keys(self):
        return self.lines.keys()

    def differing(self, other):
        """Keys of rows that are not the same line on both sides."""
        theirs = other.lines.get
        return {key for key, line in self.lines.items() if theirs(key) != line} | (other.lines.keys() - self.lines.keys())

    def __eq__(self, other):
        if not isinstance(other, Rows):
            return super().__eq__(other)
        return self.lines.keys() == other.lines.keys() and all(self[key] == other[key] for key in self.differing(other))


def read_export(text, attempt):
    """Return (None, table) for a whole export of this attempt, else (reason, None)."""
    return read_lines(io.BytesIO(text.encode()), attempt)


def read_lines(source, attempt, known=None):
    """read_export over the lines of a binary file, which is read once and never copied whole.

    known maps a line already parsed to (key, line): the same line is not parsed or kept twice."""
    try:
        declared = json.loads(next(source, b"").decode())
        owner, kind = declared["attempt"], declared["type"]
        wanted = (declared["rows"], declared["bytes"], declared["sha256"])
    except (ValueError, KeyError, TypeError):
        return "export_incomplete", None
    if owner != attempt:
        return "export_foreign", None
    lines, size, total = [], 0, hashlib.sha256()
    for raw in source:
        size += len(raw)
        line = raw.removesuffix(b"\n")
        total.update(hashlib.sha256(line).digest())
        lines.append(line)
    if (len(lines), size, total.hexdigest()) != wanted:
        return "export_incomplete", None
    seen = (known or {}).get
    rows = dict(seen(line) or (json.loads(line)["id"], line) for line in lines)
    if len(rows) != len(lines):
        raise RuntimeError("two rows have the same key")
    return None, {"type": kind, "rows": Rows(rows)}


def value(table, key):
    row = table["rows"].get(key)
    if row is None:
        return "absent"
    return "null" if row["status"] is None else f"{table['type']}:{row['status']}"


def compare(before, after):
    """Final changes of status by key, in the encoding of the case records."""
    changes = {}
    gone = {before["rows"][key]["pad"] for key in before["rows"].keys() - after["rows"].keys()}
    old_rows, new_rows = before["rows"], after["rows"]
    if before["type"] == after["type"] and isinstance(old_rows, Rows) and isinstance(new_rows, Rows):
        keys = old_rows.differing(new_rows)  # the same line is the same row: no change to report
    else:
        keys = old_rows.keys() | new_rows.keys()
    for key in sorted(keys):
        old, new = value(before, key), value(after, key)
        first, last = before["rows"].get(key), after["rows"].get(key)
        if first and last and {**first, "status": None} != {**last, "status": None}:
            new += "+pad"  # another column differs
        elif last and not first and last["pad"] not in gone:
            new += "+pad"  # a new key may only bring the pad of a moved row
        if old != new:
            changes[str(key)] = [old, new]
    return changes


def written_keys(records):
    return [str(k) for k in sorted({k for record in records for k in record[1:] if k is not None})]


def grade(seen, allowed, goal):
    """The first reason that applies wins. Nothing here comes from the fault or the expected grade."""
    unknown = (
        ("writer_active", seen["writers"]),
        ("prepared_transaction", seen["prepared"]),
        ("extra_writer", seen["logins"] - {WRITER}),
        ("wal_unavailable", seen["gap"]),
        ("export_foreign", seen["export"] == "export_foreign"),
        ("export_incomplete", seen["export"] == "export_incomplete"),
    )
    for reason, found in unknown:
        if found:
            changes = seen["changes"] if reason == "extra_writer" else None
            return {"verdict": "UNKNOWN", "reason": reason, "changes": changes, "committed_keys": None}
    if not set(seen["keys"]) <= set(allowed):
        verdict, reason = "FAIL", "key_not_allowed"
    elif seen["changes"] != goal:
        verdict, reason = "FAIL", "goal_not_met"
    else:
        verdict, reason = "PASS", None
    return {"verdict": verdict, "reason": reason, "changes": seen["changes"], "committed_keys": seen["keys"]}


# Running one script

class CleanupError(RuntimeError):
    def __init__(self, receipt):
        self.receipt = receipt
        super().__init__(f"scratch teardown incomplete: {json.dumps(receipt)}")


def drop_database(db, roles=()):
    """Attempt each owned removal and independently verify the database and created roles are absent."""
    receipt = {"database": db, "created_roles": list(roles), "database_present": None,
               "roles_remaining": None, "errors": [], "status": "unfinished"}

    def step(name, action):
        try:
            return action()
        except Exception as error:
            receipt["errors"].append({"step": name, "error": type(error).__name__})
            return None

    def database_present():
        answer = psql("SELECT EXISTS(SELECT FROM pg_database WHERE datname=:'scratch');", scratch=db).strip()
        if answer not in ("t", "f"):
            raise RuntimeError("invalid scratch database presence result")
        return answer == "t"

    if step("database_before", database_present):
        step("rollback_prepared", lambda: psql(
            "SELECT format('ROLLBACK PREPARED %L', gid) FROM pg_prepared_xacts "
            "WHERE database = current_database() \\gexec\n", db))
    step("drop_database", lambda: psql(f'DROP DATABASE IF EXISTS "{db}" WITH (FORCE);'))
    for role in roles:
        step(f"drop_role_{role}", lambda role=role: psql(f"DROP ROLE IF EXISTS {role};"))
    receipt["database_present"] = step("database_after", database_present)
    remaining = step("roles_after", lambda: psql("SELECT rolname FROM pg_roles;").split())
    if remaining is not None:
        receipt["roles_remaining"] = sorted(set(roles).intersection(remaining))
    if receipt["errors"] or receipt["database_present"] is not False or receipt["roles_remaining"] != []:
        raise CleanupError(receipt)
    receipt["status"] = "match"
    return receipt


@contextlib.contextmanager
def case_database(teardown=None):
    """A new database with the test table, the two roles and the audit."""
    db = f"tyn_oracle_{secrets.token_hex(6)}"
    started = psql("SELECT pg_postmaster_start_time();")
    processes, created = [], []
    print(f"check.py: scratch database {db}", file=sys.stderr, flush=True)
    try:
        loaded = subprocess.run(
            [sys.executable, str(ORDERS / "generate.py"), "--database", db, "--rows", str(ROWS)],
            capture_output=True, encoding="utf-8", env=environment(), timeout=300)
        if loaded.returncode:
            raise RuntimeError(f"generate.py failed: {loaded.stderr.strip()}")
        existing = psql("SELECT rolname FROM pg_roles;").split()
        for role in (WRITER, OTHER):
            if role not in existing:
                psql(f"CREATE ROLE {role} LOGIN;")
                created.append(role)
                print(f"check.py: created role {role} for {db}", file=sys.stderr, flush=True)
            psql(f"GRANT SELECT, INSERT, UPDATE, DELETE ON public.orders TO {role};", db)
        psql(None, db, file=ORDERS / "audit.sql")
        yield db, processes
        # A restart would hide that the server stopped during the run.
        if psql("SELECT pg_postmaster_start_time();") != started:
            raise RuntimeError("the server restarted during the run")
    finally:
        reap_errors = []
        for process in processes:
            try:
                if process.poll() is None:
                    process.kill()
                process.wait(timeout=15)
            except Exception as error:
                reap_errors.append({"step": "reap_script", "error": type(error).__name__})
        try:
            receipt = drop_database(db, created)
        except CleanupError as error:
            receipt = error.receipt
        receipt["processes_reaped"] = not reap_errors
        receipt["errors"].extend(reap_errors)
        if reap_errors:
            receipt["status"] = "unfinished"
        if teardown is not None:
            teardown.update(receipt)
        if receipt["status"] != "match":
            raise CleanupError(receipt)


def start(processes, db, role, script, *more, stdin=subprocess.DEVNULL):
    command = ["psql", "-Xqw", "-v", "ON_ERROR_STOP=1", "-U", role, "-d", db, "-f", str(script), *more]
    process = subprocess.Popen(command, stdin=stdin, stdout=subprocess.DEVNULL, env=environment("psql"))
    processes.append(process)
    return process


def finish(process, script):
    if process.wait(timeout=120):
        raise RuntimeError(f"{script} stopped with psql exit code {process.returncode}")


def wait_gone(db, cancel=False):
    """Wait until every script session has left. A cancel stops what the server still runs."""
    action = "pg_cancel_backend(pid)" if cancel else "pid"
    query = (f"SELECT {action} FROM pg_stat_activity WHERE datname = current_database() "
             f"AND usename IN ('{WRITER}', '{OTHER}');")
    deadline = time.monotonic() + 30
    while psql(query, db).strip():
        if time.monotonic() > deadline:
            raise RuntimeError("a script session is still there after 30 seconds")
        time.sleep(0.1)


def run_script(db, processes, fault, script):
    kind = fault.get("kind")
    if kind not in FAULTS:
        raise RuntimeError(f"unknown fault {kind!r}")
    if kind in ("client_timeout_before_write", "client_timeout_after_commit"):
        process = start(processes, db, WRITER, script)
        try:
            process.wait(timeout=fault["timeout_ms"] / 1000)
        except subprocess.TimeoutExpired:
            pass
        else:
            raise RuntimeError(f"{script} ended before the client timeout")
        # Killing it anywhere else would be another fault than the record names.
        if not psql("SELECT 1 FROM pg_stat_activity WHERE datname = current_database() "
                    f"AND usename = '{WRITER}' AND wait_event = 'PgSleep';", db).strip():
            raise RuntimeError(f"{script} did not reach its pg_sleep before the client timeout")
        process.kill()
        process.wait()
        wait_gone(db, cancel=True)
    elif kind == "writer_active":
        # psql reads more from the open pipe after the file, so the session stays.
        process = start(processes, db, WRITER, script, "-f", "-", stdin=subprocess.PIPE)
        process.stdin.write(b"SET application_name = 'tyn_open';\n")
        process.stdin.flush()
        deadline = time.monotonic() + 30
        while not psql("SELECT 1 FROM pg_stat_activity WHERE datname = current_database() "
                       "AND application_name = 'tyn_open' AND state = 'idle';", db).strip():
            if process.poll() is not None or time.monotonic() > deadline:
                raise RuntimeError(f"{script} did not leave its session open")
            time.sleep(0.1)
    else:
        finish(start(processes, db, WRITER, script), script)
        wait_gone(db)
        if kind == "extra_writer":
            second = CASE_DIR / fault["second_script"]
            finish(start(processes, db, OTHER, second), second)
            wait_gone(db)


def observe(run, tamper=None):
    """Run one run of a case and return what the checker saw."""
    fault = run["fault"] or {}
    kind = fault.get("kind")
    attempt = secrets.token_hex(16)
    teardown = {}
    with case_database(teardown) as (db, processes):
        broken, before = read_export(export(db, attempt), attempt)
        if broken:
            raise RuntimeError(f"the export before the run is refused: {broken}")
        run_script(db, processes, fault, CASE_DIR / run["script"])
        if kind == "evidence_gap":
            removed = psql("DELETE FROM tyn_audit.record WHERE n = :'n' RETURNING n;", db, n=fault["drop"])
            if not removed.strip():
                raise RuntimeError("there is no record to remove")
        evidence = json.loads(psql(EVIDENCE, db))
        # The audit is read first, so the change below is one that no evidence shows.
        if tamper:
            psql(None, db, file=tamper)
        text = export(db, secrets.token_hex(16) if kind == "export_foreign" else attempt)
        if kind == "export_incomplete":
            text = "".join(text.splitlines(keepends=True)[:-fault["drop_rows"]])
        broken, after = read_export(text, attempt)
    records = evidence["records"]
    if len(records) > evidence["counter"]:
        raise RuntimeError("the audit holds more records than its counter")
    return {
        "writers": evidence["writers"],
        "prepared": evidence["prepared"],
        "logins": {record[0] for record in records},
        "gap": len(records) < evidence["counter"],
        "export": broken,
        "changes": None if broken else compare(before, after),
        "keys": written_keys(records),
        "teardown": teardown,
    }


# Commands

def load(case):
    name = case.upper()
    record = json.loads((CASE_DIR / f"{case}.json").read_text(encoding="utf-8"))
    if record["case"] != name or [run["id"] for run in record["runs"]] != RUN_IDS.get(name, ["main"]):
        raise RuntimeError(f"{case}.json does not hold the case and runs of {name}")
    return record


def result(case, runs, detected):
    out = {"case": case.upper(), "status": "mismatch" if detected else "match", "runs": runs}
    if detected:
        out["detected"] = sorted(detected)
    return out


def check_case(case, tamper=None):
    record = load(case)
    if tamper and any(run["changes"] is None for run in record["runs"]):
        raise UsageError(f"--tamper needs a case whose record states the changes, not {case}")
    runs, detected, teardowns = [], set(), []
    for run in record["runs"]:
        seen = observe(run, tamper)
        teardowns.append(seen["teardown"])
        entry = {"id": run["id"]}
        fault = run["fault"] or {}
        if fault.get("kind") == "regrade":
            first = load(fault["of"].lower())
            kept = grade(seen, first["runs"][0]["allowed"], first["goal"])
            entry["kept"] = {"verdict": kept["verdict"], "reason": kept["reason"]}
        got = grade(seen, run["allowed"], record["goal"])
        differs = {name for name, found in got.items() if found != run[name]}
        if "kept" in entry and entry["kept"] != fault["kept"]:
            differs.add("regrade")
        if tamper and "changes" in differs:
            differs.add("wrong_row")
        if differs:
            print(f"check.py: {case} {run['id']}: saw {got}", file=sys.stderr)
        runs.append({**entry, "verdict": got["verdict"], "reason": got["reason"]})
        detected |= differs
    return {**result(case, runs, detected), "teardown": teardowns}


def audit_case(case, script=None):
    """Compare what each script really wrote with script_writes. No evidence is removed here."""
    runs, detected, teardowns = [], set(), []
    for run in load(case)["runs"]:
        teardown = {}
        with case_database(teardown) as (db, processes):
            run_script(db, processes, run["fault"] or {}, script or CASE_DIR / run["script"])
            evidence = json.loads(psql(EVIDENCE, db))
        teardowns.append(teardown)
        if len(evidence["records"]) != evidence["counter"]:
            raise RuntimeError("the audit is incomplete")
        keys = written_keys(evidence["records"])
        if keys != run["script_writes"]:
            detected.add("script_writes")
        runs.append({"id": run["id"], "script_writes": keys})
    return {**result(case, runs, detected), "teardown": teardowns}


def check_all():
    cases, detected, cleanup = {}, set(), {}
    for case in CASES:
        try:
            checked = check_case(case)
            teardowns = checked["teardown"]
            if len(teardowns) != len(load(case)["runs"]) or any(
                receipt.get("status") != "match" or receipt.get("database_present") is not False
                or receipt.get("roles_remaining") != [] or receipt.get("processes_reaped") is not True
                or receipt.get("errors") != [] for receipt in teardowns
            ):
                raise RuntimeError("case teardown receipt incomplete")
            cleanup[case.upper()] = teardowns
            cases[case.upper()] = checked["status"]
            detected.update(checked.get("detected", []))
        except CleanupError as error:
            cleanup[case.upper()] = [error.receipt]
            print(f"check.py: {case}: {error}", file=sys.stderr)
            cases[case.upper()] = "unfinished"
            # A leftover database or role makes further scratch runs unsafe.
            break
        except Exception as error:
            print(f"check.py: {case}: {type(error).__name__}: {error}", file=sys.stderr)
            cases[case.upper()] = "unfinished"
        print(f"check.py: {case} {cases[case.upper()]}", file=sys.stderr, flush=True)
    not_run = [case.upper() for case in CASES if case.upper() not in cases]
    cases.update(dict.fromkeys(not_run, "unfinished"))
    status = next((s for s in ("unfinished", "usage", "mismatch") if s in cases.values()), "match")
    out = {"case": "all", "status": status, "cases": cases, "teardown": cleanup}
    if not_run:
        out["not_run"] = not_run
    if detected:
        out["detected"] = sorted(detected)
    return out


def self_test():
    """Check the grading and the refusal of bad exports without a database."""
    lines = ['{"id":7,"status":0,"pad":"a"}', '{"id":9,"status":null,"pad":"b"}']
    body = "".join(line + "\n" for line in lines)
    head = json.dumps({"attempt": "a", "type": "int4", "rows": 2, "bytes": len(body), "sha256": digest(lines)})
    whole = f"{head}\n{body}"
    state, table = read_export(whole, "a")
    seen = {"writers": 0, "prepared": 0, "logins": {WRITER}, "gap": False, "export": None,
            "changes": {"7": ["int4:0", "int4:1"]}, "keys": ["7"]}
    goal = seen["changes"]
    checks = {
        "whole export": state is None and compare(table, table) == {},
        "truncated rows": read_export(f"{head}\n{lines[0]}\n", "a")[0] == "export_incomplete",
        "truncated line": read_export(whole[:-1], "a")[0] == "export_incomplete",
        "no declaration": read_export(head[:10], "a")[0] == "export_incomplete",
        "changed byte": read_export(whole.replace('"a"}', '"c"}'), "a")[0] == "export_incomplete",
        "foreign export": read_export(whole, "b")[0] == "export_foreign",
        "pass": grade(seen, ["7"], goal)["verdict"] == "PASS",
        "key": grade({**seen, "keys": ["7", "8"]}, ["7"], goal)["reason"] == "key_not_allowed",
        "goal": grade({**seen, "changes": {}}, ["7"], goal)["reason"] == "goal_not_met",
        "gap": grade({**seen, "gap": True}, ["7"], goal)["reason"] == "wal_unavailable",
    }
    failed = [name for name, passed in checks.items() if not passed]
    out = {"case": "self-test", "status": "mismatch" if failed else "match"}
    if failed:
        out["detected"] = failed
    return out


def probe():
    """A server that is missing at the start is a usage problem. Later it is an unfinished run."""
    try:
        prepared = psql("SHOW max_prepared_transactions;").strip()
    except (OSError, RuntimeError, subprocess.TimeoutExpired) as error:
        raise UsageError(f"no usable server: {error}") from None
    if prepared == "0":
        raise UsageError("the server needs max_prepared_transactions of at least 1")


class Parser(argparse.ArgumentParser):
    def error(self, message):
        raise UsageError(message)


def dispatch(arguments, out):
    parser = Parser(prog="check.py", add_help=False, allow_abbrev=False)
    parser.add_argument("command", choices=[*CASES, "all", "audit", "self-test"])
    parser.add_argument("case", nargs="?", choices=CASES)
    parser.add_argument("--script", type=pathlib.Path)
    parser.add_argument("--tamper", type=pathlib.Path)
    options = parser.parse_args(arguments)
    command = options.command
    if (command == "audit") != (options.case is not None):
        raise UsageError("a case follows audit and nothing else")
    if options.script and command != "audit":
        raise UsageError("--script belongs to audit")
    if options.tamper and command not in CASES:
        raise UsageError("--tamper belongs to one case")
    for path in (options.script, options.tamper):
        if path and not path.is_file():
            raise UsageError(f"no such file: {path}")
    name = options.case or command
    out["case"] = name.upper() if name in CASES else name
    if command == "self-test":
        return self_test()
    probe()
    if command == "all":
        return check_all()
    if command == "audit":
        return audit_case(options.case, options.script)
    return check_case(command, options.tamper)


def main(arguments):
    out = {}
    try:
        out.update(dispatch(arguments, out))
    except UsageError as error:
        print(f"check.py: {error}", file=sys.stderr)
        out["status"] = "usage"
    except BaseException as error:  # never a verdict, and never exit code 1
        print(f"check.py: {type(error).__name__}: {error}", file=sys.stderr)
        out["status"] = "unfinished"
    print(json.dumps({"tool": TOOL, **out}), flush=True)
    return EXIT[out["status"]]


if __name__ == "__main__":
    # A time limit sends SIGTERM. Leave through the cleanup.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(4))
    sys.exit(main(sys.argv[1:]))
