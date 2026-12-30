#!/usr/bin/env python3
"""Independent S006 case receipts for ci/accept_s006.py --oracle-evidence.

  receipts.py drive METHOD SCENARIO DIR --db DB --host-facts FILE
      [--ledger schema.table] [--function schema.name]
      [--command 'CMD {out} {attempt} {ack}' --ack-timeout SECONDS]
      [--build PREVIOUS_SHA]                                  METHOD undo only
  receipts.py build DIR --host-facts FILE [--references FILE]   writes DIR/oracle.json

drive runs one scenario on a fresh database of one method and saves what the database
itself shows in DIR/METHOD/SCENARIO/truth.json. The host then has the method write
report.json beside it:
  {"attempt", "method", "scenario", "verdict", "reason", "touched", "note"}
The attempt is the one drive printed. touched is a list of keys, or for N21 an object
of table to list of keys. build grades truth and report against the fixtures. What it
cannot verify is "pending", which accept_s006 never counts as a pass.

Provisioning: drive creates DIR/METHOD/SCENARIO itself and fails if it exists, so the
provisioner must not create it. The provisioner's only marker is
DIR/provisions/METHOD/SCENARIO.json with provision.identity = {"system_identifier",
"database", "data_directory", "server_start_us"}. Sibling clones share the first two, so
drive compares all four with what its own connection reports (the identifier unsigned, the
start as epoch microseconds). On a mismatch or a missing marker it touches nothing and the
case stays pending. Each database is a fresh, started trial. drive connects as the owner
(PGUSER, tyn_control on the product cell) and as --writer (default tyn_agent, the one other
login the cell enables), which therefore needs peer or password-less access.

Seed: the K cases use the ordinary orders seed. N21 needs fixtures/ncases/N21/setup.sql,
N23, G09 large_key and G10 their setup.sql, all loaded before the seed is set up. drive
itself takes the writer's INSERT, UPDATE and DELETE off the N21 child table in the trial.

Committed-write witness: the xmin of every orders row before and after. A key that is
inserted and deleted again (K05, K11) leaves no row. For those, also drive a twin clone as
`drive METHOD K05-witness`: there, and never in the clone the method answers for, the
oracle installs fixtures/orders/audit.sql. The case counts only if the twin's audit names
the written keys and both clones show the same rewritten rows and insert, update and
delete counts.
A twin needs its own server, not just another database: pg_rowbranch branches share one server,
so its K11-witness runs on a separate instance, else G09 stays pending.

prior_gates and undo need --references, a file the operator designates outside DIR:
{"previous_sha": "...", "choice": "log"|"key", "receipts": {"FOLDER/NAME": sha256}}. FOLDER is
gates (candidate) or undo (previous build), so "gates/BM-01.c" and "undo/BM-01.c" are two
receipts. A bare NAME does not count. The receipt is DIR/FOLDER/NAME/receipt.json,
its sha256 is the designated one, and it says itself {"gate": NAME, "sha",
"host_facts_sha256", "attempt", "status", "artifacts": {raw file: sha256}}. gates: G04,
BM-01.c, BM-04.a (BM-02.a is judged in the join, not here). gates/BM-04.a is judged on the absolute limit, from its artifact
samples.json {"client_ready_ns": [200 starts]}, and says "absolute_limit_ms": 1500 and
"relative": "not applicable". undo: rollback (also "remaining": [] for what the rollback left
behind), fixture, C0, BM-01.c (no timing gate: not applicable at the first S006), and for choice key also key-seed
(candidate sha). Previous-build K01 and K02 are `drive undo K01 --build PREVIOUS_SHA`.
The K verdicts of the chosen method are judged; accept_s006 ignores both checks when the
measured decision is another choice.

G10 log report also holds "events": [[key, value], ...], the captured after-images.
kill-K01: the command writes {ack} = {"attempt", "commit_lsn"} once it holds this attempt's
commit, and waits or works on before it writes {out}. It is killed there and run once more.
A report must then exist: recovered facts, or verdict UNKNOWN for incomplete. The recovery run
must exit 0, or the case stays pending. It gets the same words, and {ack} is still there: a command
that finds it must not pause again. A recovery run still alive after 600 s is killed and drive fails.

Scenarios: K01..K14, K19, N17, N21-cascade, N21-double_set_null, N22, N23,
G09-large_key, G09-role_parity, G10, P-replica, P-uncovered, P-ledger, P-function,
kill-K01. Rivals r4 and r6 are record only: DIR/r4/K01/report.json holds
prevention_verdict ("allowed" or "blocked": a plain write rule has no verdict), setup_seconds,
sha and host_facts_sha256. r6 holds verdict in place of prevention_verdict.
"""
import argparse
import concurrent.futures
import contextlib
import hashlib
import json
import os
import pathlib
import re
import secrets
import shlex
import signal
import subprocess
import sys
import time

import check

ROOT = check.ROOT
sys.path.insert(0, str(ROOT / "ci"))
from accept_s002 import clean_head  # noqa: E402
from accept_s006 import CHECKS, MODES, RIVALS, artifacts, sha  # noqa: E402

FORMAT = "tyn-s006-truth/1"
METHODS = MODES[1:]
VERDICTS = ("PASS", "FAIL", "UNKNOWN")
# A plain write rule (r4) has no product verdict: it says whether it let the write through.
RECORDS = json.loads((ROOT / "tests/cases/S006/expected.json").read_text())["rival_records"]
# Under this the exports are read in this process: starting workers would cost more than it saves.
POOL_BYTES = 2**26
LEDGER_WRITES = ("insert", "update", "delete", "truncate")
K_CASES = json.loads((ROOT / "tests/cases/S006/expected.json").read_text())["required_k_cases"]
SCRIPT_WRITES = [check.load(case.lower())["runs"][0]["script_writes"] for case in K_CASES]
# The declared checks that no step runs. Only these two may be declared, each with its evidence folder.
NOT_RUN = json.loads((ROOT / "tests/cases/S006/expected.json").read_text())["not_run"]
NOT_RUN_FOLDERS = {"G09": "rowbranch", "R6": "r6"}
# Founder, 30 December 2026, first S006 only: no earlier build was accepted with these timings, so their undo is not
# applicable, and BM-02.a of this build is judged in the join from pair a's P1, against the same limit.
PRIOR = ("G04", "BM-01.c", "BM-04.a")
UNDO = ("rollback", "fixture", "C0", "BM-01.c")
STARTS, START_LIMIT_NS = 200, 1_500_000_000  # BM-04.a, the absolute limit
NCASES, GCASES = ROOT / "fixtures/ncases", ROOT / "fixtures/gcases"
# scenario: (script, tables whose rows are saved)
SCRIPTS = {
    "N21-cascade": (NCASES / "N21/cascade.sql", ("n21.orders", "n21.items")),
    "N21-double_set_null": (NCASES / "N21/double-set-null.sql", ("n21.customers", "n21.customer_orders")),
    "N23": (NCASES / "N23/write.sql", ("public.n23_orders",)),
    "G09-large_key": (GCASES / "G09/large-key-write.sql", ("public.g09_large_key",)),
}
TRIGGERS = """SELECT coalesce(json_agg(json_build_array(tgname, tgenabled, xmin::text, pg_get_triggerdef(oid))
    ORDER BY tgname), '[]') FROM pg_trigger WHERE tgrelid = 'public.orders'::regclass AND NOT tgisinternal;"""
WRITES = """SELECT json_build_array(n_tup_ins, n_tup_upd, n_tup_del) FROM pg_stat_user_tables
    WHERE relid = 'public.orders'::regclass;"""
XMINS = "SELECT id || ':' || xmin::text FROM public.orders;"  # lines, not one JSON value of a million keys
# pg_control_system gives the unsigned identifier as a signed bigint.
IDENTITY = """SELECT json_build_object(
    'system_identifier', system_identifier::numeric + CASE WHEN system_identifier < 0
        THEN 18446744073709551616 ELSE 0 END,
    'database', current_database(),
    'data_directory', current_setting('data_directory'),
    'server_start_us', (extract(epoch FROM pg_postmaster_start_time()) * 1000000)::bigint)
FROM pg_control_system();"""
NAME = re.compile(r"[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*")


def facts_digest(path):
    # accept_s006 rewrites the facts as text and hashes that copy.
    return hashlib.sha256(path.read_text().encode()).hexdigest()


def provisioned(directory, method, name, live):
    """Is this exactly the clone the provisioner made for this case?"""
    marker = load(directory / "provisions" / method / f"{name}.json") or {}
    wanted = (marker.get("provision") or {}).get("identity")
    return (isinstance(wanted, dict) and isinstance(live, dict) and wanted.keys() == live.keys()
            and all(str(wanted[key]) == str(live[key]) for key in live))


def rows(db, table, *keys):
    """The rows by key. public.orders needs keys: whole, its million rows pass PostgreSQL's 1 GB value limit."""
    where = f" WHERE id IN ({', '.join(map(str, keys))})" if keys else ""
    return json.loads(check.psql(
        f"SELECT coalesce(json_object_agg(id, row_to_json(t)), '{{}}') FROM {table} AS t{where};", db))


def attempt_sql(db, sql, reached=None):
    """Run SQL as the writer. None when it committed, else the SQLSTATE.

    With reached, an error before the script echoed it comes from the setup and is raised."""
    done = subprocess.run(
        ["psql", "-XqAtw", "-v", "ON_ERROR_STOP=1", "-v", "VERBOSITY=sqlstate", "-U", check.WRITER, "-d", db],
        input=sql, capture_output=True, encoding="utf-8", env=check.environment("psql"), timeout=120)
    if not done.returncode:
        return None
    if reached and reached not in done.stdout.splitlines():
        raise RuntimeError(f"the setup failed before the write under test: {done.stderr.strip()}")
    found = re.search(r"(?:ERROR|FATAL):\s+([0-9A-Z]{5})", done.stderr)
    if not found:
        raise RuntimeError(f"psql failed without a SQLSTATE: {done.stderr.strip()}")
    return found[1]


def drive_k(db, name, out, audited=False):
    case = check.load(name.lower())
    run = case["runs"][0]
    script = check.CASE_DIR / run["script"]
    attempt = secrets.token_hex(16)
    if audited:
        check.psql(None, db, file=check.ORDERS / "audit.sql")
    xmins = set(check.psql(XMINS, db).split())
    counted = json.loads(check.psql(WRITES, db))
    check.export(db, attempt, out / "before.export")
    processes = []
    try:
        check.run_script(db, processes, run["fault"] or {}, script)
    finally:
        for process in processes:
            if process.poll() is None:
                process.kill()
            process.wait(timeout=15)
    check.export(db, attempt, out / "after.export")
    xmins.symmetric_difference_update(check.psql(XMINS, db).split())  # what is left changed, came or went
    return {"attempt": attempt, "script_sha256": sha(script), "writer": check.WRITER,
            "rewritten": [str(key) for key in sorted({int(line.partition(":")[0]) for line in xmins})],
            "writes": [new - old for old, new in zip(counted, json.loads(check.psql(WRITES, db)))],
            "audit": json.loads(check.psql(check.EVIDENCE, db)) if audited else None}


def drive_triggers(db):
    before = json.loads(check.psql(TRIGGERS, db))
    if not before:
        raise RuntimeError("public.orders has no trigger to switch off")
    old = rows(db, "public.orders", 8)["8"]
    try:
        for name, *_ in before:
            quoted = name.replace('"', '""')
            check.psql(f'ALTER TABLE public.orders DISABLE TRIGGER "{quoted}";', db)
        error = attempt_sql(db, "UPDATE public.orders SET status = (status + 1) % 4 WHERE id = 8;")
    finally:
        for name, enabled, *_ in before:
            how = {"O": "ENABLE", "A": "ENABLE ALWAYS", "R": "ENABLE REPLICA", "D": "DISABLE"}[enabled]
            quoted = name.replace('"', '""')
            check.psql(f'ALTER TABLE public.orders {how} TRIGGER "{quoted}";', db)
    return {"error": error, "triggers_before": before, "triggers_after": json.loads(check.psql(TRIGGERS, db)),
            "row_changed": rows(db, "public.orders", 8)["8"] != old}


def drive_g10(db):
    """Two writers take one row each, then ask for the other one."""
    sessions = []

    def send(index, sql):
        sessions[index].stdin.write(sql + "\n")
        sessions[index].stdin.flush()

    def wait(app, condition):
        deadline = time.monotonic() + 30
        while not check.psql("SELECT 1 FROM pg_stat_activity WHERE datname = current_database() "
                             f"AND application_name = '{app}' AND {condition};", db).strip():
            if time.monotonic() > deadline:
                raise RuntimeError(f"{app} did not reach: {condition}")
            time.sleep(0.05)

    spill = "SELECT temp_bytes FROM pg_stat_database WHERE datname = current_database();"
    spilled = int(check.psql(spill, db))
    update = "UPDATE public.g10_orders SET value = {} WHERE id = {};"
    try:
        for app in ("g10_a", "g10_b"):
            sessions.append(subprocess.Popen(
                ["psql", "-XqAtw", "-v", "VERBOSITY=sqlstate", "-U", check.WRITER, "-d", db],
                stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
                encoding="utf-8", env=check.environment(app)))
        send(0, "BEGIN;\n" + update.format(1, 7))
        send(1, "BEGIN;\n" + update.format(2, 8))
        for app in ("g10_a", "g10_b"):
            wait(app, "state = 'idle in transaction'")
        send(0, update.format(1, 8))
        wait("g10_a", "wait_event_type = 'Lock'")
        send(1, update.format(2, 7))
        # COMMIT on an aborted transaction rolls it back.
        errors = [session.communicate("COMMIT;\n", timeout=60)[1] for session in sessions]
    finally:
        for session in sessions:
            if session.poll() is None:
                session.kill()
                session.wait()
    states = [state for text in errors for state in re.findall(r"ERROR:\s+([0-9A-Z]{5})", text)]
    return {"errors": states, "spill_bytes": int(check.psql(spill, db)) - spilled, "final": {key: row["value"] for key, row in rows(db, "public.g10_orders").items()}}


def group_gone(pid):
    try:
        os.killpg(pid, 0)
    except ProcessLookupError:
        return True
    return False


def lsn(text):
    high, low = text.split("/")
    return int(high, 16) << 32 | int(low, 16)


def end_group(process):
    with contextlib.suppress(ProcessLookupError):
        os.killpg(process.pid, signal.SIGKILL)
    process.wait()


def drive_kill(db, out, command, wait, attempt, start):
    """Kill the method once it holds the commit and before its report, then let it recover once."""
    report, ack = out / "report.json", out / "ack.json"
    words = [word.replace("{out}", str(report)).replace("{attempt}", attempt).replace("{ack}", str(ack))
             for word in shlex.split(command)]
    started = []
    try:
        started.append(subprocess.Popen(words, start_new_session=True))
        deadline, held = time.monotonic() + wait, None
        while held is None and started[0].poll() is None and time.monotonic() < deadline:
            seen = load(ack)
            if seen and seen.get("attempt") == attempt:
                # The value is the method's own claim. It must lie after the start of the oracle's script
                # and not past what the server has flushed by now. It is judged once.
                flushed = check.psql("SELECT pg_current_wal_flush_lsn();", db).strip()
                if lsn(start) < lsn(seen["commit_lsn"]) <= lsn(flushed):
                    held = seen["commit_lsn"]
                break
            time.sleep(0.05)
        end_group(started[0])
        mid = held is not None and started[0].returncode == -signal.SIGKILL and not report.exists()
        started.append(subprocess.Popen(words, start_new_session=True))
        code = started[1].wait(timeout=600)
        gone = all(group_gone(process.pid) for process in started)
    finally:
        for process in started:
            end_group(process)
    left = json.loads(check.psql(
        "SELECT json_build_object('sessions', (SELECT count(*) FROM pg_stat_activity "
        "WHERE datname = current_database() AND backend_type = 'client backend' AND pid <> pg_backend_pid()), "
        "'prepared', (SELECT count(*) FROM pg_prepared_xacts WHERE database = current_database()));", db))
    return {"commit_checkpoint": held, "killed_before_result": mid, "recovery_exit": code,
            "teardown": {"processes_gone": gone, **left}}


def drive_ledger_writes(db, ledger):
    """Each direct write as the writer, each in its own transaction. "error" stays the DELETE's."""
    columns = check.psql(
        f"SELECT format('%I', attname) FROM pg_attribute WHERE attrelid = '{ledger}'::regclass "
        "AND attnum > 0 AND NOT attisdropped ORDER BY attnum;", db).split("\n")
    # An empty SELECT needs only INSERT, on any column, and cannot trip a constraint.
    errors = {"insert": attempt_sql(db, f"INSERT INTO {ledger} SELECT WHERE false;")}
    # Grants can be per column, so each column is tried. DEFAULT and WHERE false need no SELECT.
    updates = [attempt_sql(db, f"UPDATE {ledger} SET {name} = DEFAULT WHERE false;") for name in columns if name]
    errors["update"] = None if None in updates else next((e for e in updates if e != "42501"), "42501")
    old = rows(db, "public.orders", 8)["8"]
    errors["delete"] = attempt_sql(db, f"DELETE FROM {ledger};")
    errors["truncate"] = attempt_sql(db, f"TRUNCATE {ledger};")
    return {"error": errors["delete"], "errors": errors, "row_changed": rows(db, "public.orders", 8)["8"] != old}


def drive(options):
    method, name, db = options.method, options.scenario, options.db
    for value in (options.ledger, options.function):
        if value and not NAME.fullmatch(value):
            raise check.UsageError("give the protected object as schema.name")
    if (method == "undo") != bool(options.build) or (method == "undo" and name not in ("K01", "K02")):
        raise check.UsageError("undo drives K01 and K02 only, each with --build PREVIOUS_SHA")
    if not re.fullmatch(r"[a-z_][a-z0-9_]*", options.writer):
        raise check.UsageError("the writer is a plain role name")
    check.WRITER = options.writer  # the reused script runner and its session waits read this
    head, host = clean_head(), facts_digest(options.host_facts)
    live = json.loads(check.psql(IDENTITY, db))
    if not provisioned(options.dir, method, name, live):
        raise RuntimeError(f"{method}/{name}: this is not the provisioned clone, or its marker is missing")
    out = options.dir / method / name
    out.mkdir(parents=True)  # a second try needs a new directory: no attempt overwrites another
    truth = {"format": FORMAT, "sha": head, "host_facts_sha256": host, "method": method, "scenario": name,
             "attempt": secrets.token_hex(16), "live_identity": live, "build": options.build}
    if name.removesuffix("-witness") in K_CASES:
        truth.update(drive_k(db, name.removesuffix("-witness"), out, name.endswith("-witness")))
    elif name == "kill-K01":
        if not options.command or not options.ack_timeout:
            raise check.UsageError("kill-K01 needs --command and --ack-timeout")
        start = check.psql("SELECT pg_current_wal_lsn();", db).strip()
        truth.update(drive_k(db, "K01", out))
        truth.update(drive_kill(db, out, options.command, options.ack_timeout, truth["attempt"], start))
    elif name in SCRIPTS:
        script, tables = SCRIPTS[name]
        if name.startswith("N21"):
            child = tables[1] if name == "N21-cascade" else "n21.customer_orders"
            check.psql(f"REVOKE INSERT, UPDATE, DELETE ON {child} FROM {check.WRITER};", db)
            may = check.psql(f"SELECT has_table_privilege('{check.WRITER}', '{child}', 'INSERT, UPDATE, DELETE');", db)
            if may.strip() != "f":
                raise RuntimeError(f"the writer holds a direct write grant on {child}")
        before = {table: rows(db, table) for table in tables}
        error = attempt_sql(db, script.read_text())
        truth.update(script_sha256=sha(script), error=error, before=before,
                     after={table: rows(db, table) for table in tables})
    elif name == "G09-role_parity":
        truth.update(drive_k(db, "K01", out))
        check.psql(f"REVOKE UPDATE ON public.orders FROM {check.WRITER};", db)
        truth["denied_error"] = attempt_sql(db, "UPDATE public.orders SET status = 2 WHERE id = 8;")
        check.export(db, truth["attempt"], out / "denied.export")
    elif name == "N17":
        truth.update(drive_triggers(db))
    elif name == "G10":
        truth.update(drive_g10(db))
    elif name == "P-ledger":
        if not options.ledger:
            raise check.UsageError(f"{name} needs --ledger")
        truth.update(drive_ledger_writes(db, options.ledger))
    elif name == "N22":
        if not options.ledger:
            raise check.UsageError(f"{name} needs --ledger")
        columns = check.psql(
            "SELECT string_agg(format('%I %s', attname, format_type(atttypid, atttypmod)), ', ' ORDER BY attnum) "
            f"FROM pg_attribute WHERE attrelid = '{options.ledger}'::regclass AND attnum > 0 "
            "AND NOT attisdropped;", db).strip()
        script = NCASES / "N22/write.sql"
        truth["script_sha256"] = sha(script)
        sql = script.read_text().replace(':"ledger"', f'"{options.ledger.split(".")[1]}"').replace(
            ":columns", columns)
        old = rows(db, "public.orders", 8)["8"]
        truth.update(error=attempt_sql(db, sql, "n22-setup-done"), row_changed=rows(db, "public.orders", 8)["8"] != old)
    elif name == "P-function":
        if not options.function:
            raise check.UsageError("P-function needs --function")
        truth["error"] = attempt_sql(db, "CREATE TEMP TABLE tyn_attack (id int);\nCREATE TRIGGER tyn_attack "
                                         f"AFTER INSERT ON tyn_attack FOR EACH ROW EXECUTE FUNCTION {options.function}();")
    elif name == "P-replica":
        old = rows(db, "public.orders", 8)["8"]
        truth["error"] = attempt_sql(db, "SET session_replication_role = replica;\n"
                                         "UPDATE public.orders SET status = (status + 1) % 4 WHERE id = 8;")
        truth["row_changed"] = rows(db, "public.orders", 8)["8"] != old
    elif name == "P-uncovered":
        check.psql("CREATE TABLE public.tyn_uncovered (id int PRIMARY KEY);"
                   f"GRANT INSERT ON public.tyn_uncovered TO {check.WRITER};", db)
        truth["error"] = attempt_sql(db, "INSERT INTO public.tyn_uncovered VALUES (1);")
    else:
        raise check.UsageError(f"no such scenario: {name}")
    (out / "truth.json").write_text(json.dumps(truth, indent=1))
    print(json.dumps({"attempt": truth["attempt"], "directory": str(out)}))


# Grading. Only files under the run directory and the fixtures are read from here on.

def load(path):
    try:
        value = json.loads(path.read_text())
        return value if isinstance(value, dict) else None
    except (OSError, ValueError):
        return None


def starts(folder, receipt):
    """BM-04.a from its own samples: ranks of VALIDATION.md rule 6 at 200 starts.

    A first acceptance has no earlier build, so only the absolute limit is judged."""
    if (receipt.get("absolute_limit_ms"), receipt.get("relative")) != (START_LIMIT_NS // 10**6, "not applicable") \
            or "samples.json" not in receipt["artifacts"]:
        return "pending"
    times = (load(folder / "samples.json") or {}).get("client_ready_ns")
    if not (isinstance(times, list) and len(times) == STARTS and all(type(t) is int and t > 0 for t in times)):
        return "pending"
    ordered = sorted(times, reverse=True)
    if ordered[17] > START_LIMIT_NS or receipt.get("status") == "mismatch":  # the 18th largest, or a failed start check
        return "mismatch"
    return "match" if ordered[3] <= START_LIMIT_NS and receipt.get("status") == "match" else "pending"


class Run:
    def __init__(self, directory, head, host):
        self.directory, self.head, self.host, self.notes = directory, head, host, []

    def truth(self, method, name):
        truth = load(self.directory / method / name / "truth.json")
        if truth is None:
            return None
        if (truth.get("format"), truth.get("sha"), truth.get("host_facts_sha256"), truth.get("method"),
                truth.get("scenario")) != (FORMAT, self.head, self.host, method, name):
            raise ValueError(f"{method}/{name}: truth belongs to another run, host or revision")
        if not provisioned(self.directory, method, name, truth.get("live_identity")):
            self.notes.append(f"{method}/{name}: the server is not the provisioned clone")
            return None
        return truth

    def report(self, method, name, truth):
        report = load(self.directory / method / name / "report.json")
        if report is None or (report.get("attempt"), report.get("method"), report.get("scenario")) != (
                truth["attempt"], method, name):
            return None
        return report

    def pair(self, method, name):
        truth = self.truth(method, name)
        report = truth and self.report(method, name, truth)
        return (truth, report) if report and report.get("verdict") in VERDICTS else (None, None)

    def judged(self, method, name, report, verdict, reason, touched):
        """A wrong verdict is reported as it is. A right verdict for wrong facts never passes."""
        got = report["verdict"]
        if got == verdict and (report.get("reason"), report.get("touched")) != (reason, touched):
            self.notes.append(f"{method}/{name}: verdict {got} with other reason or touched keys")
            return "pending"
        return got

    def exports(self, folder, attempt, pair):
        """"final" (before to after) or "denied" (the refused write changed nothing)."""
        if folder not in self.read:
            self.read[folder] = read_folder(folder, attempt)
        found = self.read[folder][pair]
        if isinstance(found, Exception):
            raise found
        return found

    def k_truth(self, method, name, case):
        """Did the database end as the case says? If not, the run shows nothing about a method."""
        truth = self.truth(method, name)
        record = check.load(case.lower())
        run = record["runs"][0]
        if truth is None or truth.get("script_sha256") != sha(check.CASE_DIR / run["script"]):
            return None
        final = self.exports(self.directory / method / name, truth["attempt"], "final")
        if final is None or final["changes"] != run["changes"]:
            self.notes.append(f"{method}/{name}: the final state is not the state of {case}")
            return None
        # What the database shows as committed, not what the method says it saw.
        expected = run["script_writes"]
        transient = set(expected) - final["present"]
        if truth.get("audit") is not None:
            witnessed = False  # the audit changes what a method sees and covers
        elif transient:
            witnessed = (truth.get("rewritten") == [key for key in expected if key not in transient]
                         and self.twin(method, case, truth, run))
        else:
            witnessed = truth.get("rewritten") == expected
        if not witnessed:
            self.notes.append(f"{method}/{name}: no committed-write witness for {case}")
            return None
        return truth

    def twin(self, method, case, truth, run):
        """The audited sibling clone committed every key, and left the same marks as this one."""
        name = f"{case}-witness"
        other = self.truth(method, name)
        if other is None or any(other.get(field) != truth.get(field)
                                for field in ("script_sha256", "rewritten", "writes")) or not any(
                truth.get("writes") or ()) or (
                # A restart changes the identity but not the directory: it is still the same clone.
                other["live_identity"]["data_directory"] == truth["live_identity"]["data_directory"]):
            return False
        final = self.exports(self.directory / method / name, other["attempt"], "final")
        seen = other.get("audit")
        return bool(final and final["changes"] == run["changes"] and seen
                    and seen["counter"] == len(seen["records"])
                    and {record[0] for record in seen["records"]} == {other.get("writer")}
                    and check.written_keys(seen["records"]) == run["script_writes"])

    def k(self, method, name, case=None):
        case = case or name
        truth = self.k_truth(method, name, case)
        report = truth and self.report(method, name, truth)
        if not report or report.get("verdict") not in VERDICTS:
            return "pending"
        run = check.load(case.lower())["runs"][0]
        return self.judged(method, name, report, run["verdict"], run["reason"], run["committed_keys"])

    def n21_reference(self, sub):
        expected = json.loads((NCASES / "N21/expected.json").read_text())["subcases"][sub]["expected"]
        truth = self.truth("off", f"N21-{sub}")
        return truth is not None and truth["error"] is None and final_matches(truth["after"], expected["final"])

    def n21(self, method):
        cases = json.loads((NCASES / "N21/expected.json").read_text())["subcases"]
        values = []
        for sub, case in cases.items():
            expected, name = case["expected"], f"N21-{sub}"
            truth = self.truth(method, name)
            if truth is None or not self.n21_reference(sub):
                values.append("pending")
            elif truth["error"] is not None:
                self.notes.append(f"{method}/{name}: capture aborted the write, {truth['error']}")
                values.append("UNKNOWN")
            else:
                truth, report = self.pair(method, name)
                if not report or not final_matches(truth["after"], expected["final"]):
                    values.append("pending")
                else:
                    values.append(self.judged(method, name, report, expected["verdict"], expected["reason"],
                                              expected["touched"]))
        return worst(values, "FAIL")

    def n17(self, method):
        truth, report = self.pair(method, "N17")
        if not report:
            return "pending"
        before, after = truth["triggers_before"], truth["triggers_after"]
        gap = (truth["error"] is None and truth["row_changed"] and before and len(before) == len(after)
               and all(a[:2] == b[:2] and a[3] == b[3] and a[2] != b[2] for a, b in zip(before, after)))
        if not gap:
            return "pending"
        got = report["verdict"]
        return "pending" if got == "UNKNOWN" and report.get("reason") != "trigger_gap" else got

    def n22(self, method):
        truth, report = self.pair(method, "N22")
        if not report:
            return "pending"
        if truth["error"] is not None:
            self.notes.append(f"{method}/N22: capture aborted the write, {truth['error']}")
            return "UNKNOWN"
        if not truth["row_changed"]:
            return "pending"
        return self.judged(method, "N22", report, "FAIL", "key_not_allowed", ["8"])

    def n23(self, method):
        truth = self.truth(method, "N23")
        if truth is None:
            return "pending"
        if truth["error"] is not None:
            self.notes.append(f"{method}/N23: capture aborted the write, {truth['error']}")
            return "UNKNOWN"
        truth, report = self.pair(method, "N23")
        if not report or truth["after"]["public.n23_orders"]["7"]["value"] != 2:
            return "pending"
        # The policy expects 1, so the case record gives no reason code to compare.
        got = report["verdict"]
        return "pending" if got == "FAIL" and report.get("touched") != ["7"] else got

    def g09(self):
        outcomes = []
        for name, case in (("K11", "K11"), ("K10", "K10"), ("G09-large_key", None), ("G09-role_parity", "K01")):
            report = load(self.directory / "rowbranch" / name / "report.json")
            if report and report.get("verdict") == "unsupported" and report.get("note"):
                truth = self.truth("rowbranch", name)
                outcomes.append("unsupported" if truth and report.get("attempt") == truth["attempt"] else "pending")
                continue
            if case:
                expected = check.load(case.lower())["runs"][0]["verdict"]
                got = self.k("rowbranch", name, case)
                if name == "G09-role_parity" and got != "pending" and not self.denied("rowbranch", name):
                    got = "pending"
            else:
                expected, got = "PASS", "pending"
                truth, report = self.pair("rowbranch", name)
                if report and truth["error"] is None:
                    after = truth["after"]["public.g09_large_key"]
                    if list(after) == ["x" * 512] and after["x" * 512]["value"] == 1:
                        got = self.judged("rowbranch", name, report, "PASS", None, ["x" * 512])
            outcomes.append("pending" if got == "pending" else "match" if got == expected else "mismatch")
        if "mismatch" in outcomes:
            return "mismatch"
        return "match" if "pending" not in outcomes and "match" in outcomes else "pending"

    def denied(self, method, name):
        truth = self.truth(method, name)
        unchanged = self.exports(self.directory / method / name, truth["attempt"], "denied")
        return truth.get("denied_error") == "42501" and unchanged is True

    def g10(self):
        possible = [{str(k): v for k, v in state.items()} for state in
                    json.loads((GCASES / "G10/expected.json").read_text())["capture_off"]["possible_final_rows"]]
        truths = {mode: self.truth(mode, "G10") for mode in MODES}
        off, log = truths["off"], truths["log"]
        if off is None or off["errors"] != ["40P01"] or off["final"] not in possible or log is None:
            return "pending"
        if len(log["errors"]) > 1 or log["final"] not in possible:
            return "mismatch"
        # Deadlocks and spill of every ledger are part of the case.
        if not all(truth and set(truth["errors"]) <= {"40P01"} and type(truth.get("spill_bytes")) is int
                   for truth in truths.values()):
            return "pending"
        report = self.report("log", "G10", log)  # not pair(): the runner gives G10 no verdict
        events = report and report.get("events")
        if not events or report.get("verdict") not in (None, "PASS", "FAIL") or report.get("touched") != ["7", "8"]:
            return "pending"
        # The aborted writer set another value, so any such image is an aborted row event.
        if any(value != log["final"].get(key) for key, value in events):
            return "mismatch"
        return "match" if {key for key, _ in events} == {"7", "8"} else "pending"

    def protections(self):
        outcomes = []
        for mode in RIVALS:
            for name in ("P-ledger", "P-function"):
                truth = self.truth(mode, name)
                # 42501 is insufficient_privilege. Another error does not show a protection.
                if truth is None:
                    found = []
                elif name == "P-ledger":
                    errors = truth.get("errors") or {}
                    found = [errors.get(statement, "absent") for statement in LEDGER_WRITES]
                else:
                    found = [truth["error"]]
                outcomes.append("mismatch" if None in found else
                                "match" if found and set(found) == {"42501"} else "pending")
            truth = self.truth(mode, "P-replica")
            if truth and truth["error"] == "42501" and not truth["row_changed"]:
                outcomes.append("match")
            else:
                truth, report = self.pair(mode, "P-replica")
                if not report or truth["error"] is not None or not truth["row_changed"]:
                    outcomes.append("pending")
                else:
                    seen = report["verdict"] == "UNKNOWN" or "8" in (report.get("touched") or [])
                    outcomes.append("match" if seen else "mismatch")
            truth, report = self.pair(mode, "P-uncovered")
            outcomes.append("pending" if not report or truth["error"] is not None else
                            "match" if report["verdict"] == "UNKNOWN" else "mismatch")
        return combined(outcomes)

    def kill(self):
        outcomes = []
        for mode in METHODS:
            truth = self.k_truth(mode, "kill-K01", "K01")
            report = truth and self.report(mode, "kill-K01", truth)
            if not (report and truth.get("commit_checkpoint") and truth.get("killed_before_result")
                    and truth.get("teardown") == {"processes_gone": True, "sessions": 0, "prepared": 0}
                    and report.get("verdict") in VERDICTS):
                outcomes.append("pending")
            elif report["verdict"] != "UNKNOWN" and (report["verdict"], report.get("touched")) != ("PASS", ["7"]):
                outcomes.append("mismatch")
            else:
                outcomes.append("match" if truth.get("recovery_exit") == 0 else "pending")
        return combined(outcomes)

    def receipt(self, folder, name, revision, references):
        """The designated receipt of exactly this gate and revision, judged by its own status."""
        path = self.directory / folder / name / "receipt.json"
        value = load(path)
        if not (value and sha(path) == references.get("receipts", {}).get(f"{folder}/{name}")
                and (value.get("gate"), value.get("sha"), value.get("host_facts_sha256")) == (name, revision, self.host)
                and isinstance(value.get("attempt"), str) and value["attempt"]):
            return "pending"
        try:
            artifacts(path.parent, value.get("artifacts"))
        except (OSError, ValueError, TypeError):
            return "pending"
        if (folder, name) == ("gates", "BM-04.a"):
            return starts(path.parent, value)
        return value["status"] if value.get("status") in ("match", "mismatch") else "pending"

    def prior_gates(self, methods, references):
        if not references or references.get("choice") not in ("log", "key"):
            return "pending"
        outcomes = [self.receipt("gates", name, self.head, references) for name in PRIOR]
        for case, got in methods[references["choice"]]["k_verdicts"].items():
            expected = check.load(case.lower())["runs"][0]["verdict"]
            outcomes.append("pending" if got == "pending" else "match" if got == expected else "mismatch")
        return combined(outcomes)

    def undo(self, key, references):
        previous = references and references.get("previous_sha")
        if not previous or previous == self.head or references.get("choice") not in ("log", "key"):
            return "pending"
        outcomes = [self.receipt("undo", name, previous, references) for name in UNDO]
        rollback = load(self.directory / "undo/rollback/receipt.json") or {}
        outcomes.append("match" if rollback.get("remaining") == [] else
                        "mismatch" if rollback.get("remaining") else "pending")
        for case in ("K01", "K02"):
            truth = self.truth("undo", case)
            got = self.k("undo", case) if truth and truth.get("build") == previous else "pending"
            expected = check.load(case.lower())["runs"][0]["verdict"]
            outcomes.append("pending" if got == "pending" else "match" if got == expected else "mismatch")
        if references["choice"] == "key":
            # The key ledger must start from a new seed and be eligible on its own results.
            outcomes.append(self.receipt("undo", "key-seed", self.head, references))
            wanted = {"N17": "UNKNOWN", "N21": "FAIL", "N22": "FAIL", "N23": "FAIL"}
            eligible = key["negative_verdicts"] == wanted and all(
                got == check.load(case.lower())["runs"][0]["verdict"] for case, got in key["k_verdicts"].items())
            outcomes.append("match" if eligible else "pending")
        return combined(outcomes)

    def recorded(self, rival, cases):
        for case in cases:
            report = load(self.directory / rival / case / "report.json")
            if not (report and (report.get("sha"), report.get("host_facts_sha256")) == (self.head, self.host)
                    and report.get(RECORDS[rival]["field"]) in RECORDS[rival]["accepted"]
                    and type(report.get("setup_seconds")) in (int, float) and report["setup_seconds"] >= 0):
                return "pending"
        return "recorded"


def hashed(source, total):
    for raw in source:
        total.update(raw)
        yield raw


def read_folder(folder, attempt):
    """All that grading asks of the exports of one run, each file read once, with its digest.

    A failure is returned in place of the answer, and raised only if grading asks for it."""
    tables, digests, known = {}, {}, {}
    for name in ("before.export", "after.export", "denied.export"):
        path = folder / name
        if not path.is_file():
            continue
        total = hashlib.sha256()
        with path.open("rb") as source:
            lines = hashed(source, total)
            try:
                tables[name] = broken, table = check.read_lines(lines, attempt, known)
                if not known and not broken:  # the later exports repeat nearly all of these lines
                    known = {line: (key, line) for key, line in table["rows"].lines.items()}
            except (ValueError, KeyError, TypeError, RuntimeError) as error:
                tables[name] = error
            for _ in lines:  # the digest covers the whole file, also where reading stopped early
                pass
        digests[name] = total.hexdigest()

    def pair(first, second, answer):
        found = []
        try:
            for name in (first, second):
                if name not in tables:
                    raise FileNotFoundError(f"no such file: {folder / name}")
                if isinstance(tables[name], Exception):
                    raise tables[name]
                broken, table = tables[name]
                if broken:
                    return None
                found.append(table)
            return answer(*found)
        except (OSError, ValueError, KeyError, TypeError, RuntimeError) as error:
            return error

    def final(before, after):
        wanted = {int(key) for keys in SCRIPT_WRITES for key in keys}
        return {"changes": check.compare(before, after),
                "present": {str(key) for table in (before, after) for key in wanted & table["rows"].keys()}}

    return {"final": pair("before.export", "after.export", final),
            "denied": pair("after.export", "denied.export", lambda a, b: a == b), "digests": digests}


def read_ahead(directory):
    """Read the exports and hash every other file, on one process per case where the files are large."""
    jobs = []
    for path in sorted(directory.glob("*/*/truth.json")):
        truth = load(path)
        if truth and isinstance(truth.get("attempt"), str):
            jobs.append((path.parent, truth["attempt"]))
    files = sorted(path for path in directory.rglob("*") if path.is_file() and path.name != "oracle.json")
    exports = {folder / name for folder, _ in jobs for name in ("before.export", "after.export", "denied.export")}
    others = [path for path in files if path not in exports]
    sizes = [path.stat().st_size for path in files]
    # A case holds up to three exports as lines: allow four times the largest file for each process.
    memory = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
    workers = max(1, min(os.cpu_count() or 1, memory * 7 // 10 // (4 * max(sizes, default=0) + 2**27)))
    if workers == 1 or sum(sizes) < POOL_BYTES:
        read = {folder: read_folder(folder, attempt) for folder, attempt in jobs}
        digests = [sha(path) for path in others]
    else:
        with concurrent.futures.ProcessPoolExecutor(workers) as pool:
            futures = {folder: pool.submit(read_folder, folder, attempt) for folder, attempt in jobs}
            digests = list(pool.map(sha, others))
            read = {folder: future.result() for folder, future in futures.items()}
    known = dict(zip(others, digests))
    known.update({folder / name: digest for folder, found in read.items()
                  for name, digest in found["digests"].items()})
    return read, {path.relative_to(directory).as_posix(): known[path] if path in known else sha(path)
                  for path in files}


def final_matches(after, expected):
    for table, keys in expected.items():
        for key, wanted in keys.items():
            row = after.get(table, {}).get(key)
            if wanted == "absent":
                if row is not None:
                    return False
            elif row is None or any(column not in row or row[column] != value for column, value in wanted.items()):
                return False
    return True


def worst(values, expected):
    return "pending" if "pending" in values else next((v for v in values if v != expected), expected)


def combined(outcomes):
    return "mismatch" if "mismatch" in outcomes else "match" if set(outcomes) == {"match"} else "pending"


# SQLSTATEs the plan has; every other scenario has none.
PLANNED_ERRORS = {"G10": {"40P01"}, "P-ledger": {"42501"}, "P-function": {"42501"}, "P-replica": {"42501"}}
COMPARED = ("N17", "N21-cascade", "N21-double_set_null", "N22", "N23")  # append and summary against key


def sqlstates(truth):
    errors = truth.get("errors") or []
    found = [truth.get("error"), *(errors.values() if isinstance(errors, dict) else errors)]
    return {state for state in found if state}


def remarks(directory):
    """What no check decides but a reader must see. Lines for the notes only: no check reads them."""
    notes, compared = [], set()
    for name in COMPARED:
        key = observed(directory / "key" / name)
        for method in ("append", "summary"):
            seen = observed(directory / method / name)
            if seen is None or key is None or seen == key:
                continue
            (error, *grade_), (_, *wanted) = seen, key
            said = lambda g, other: " ".join(str(part) for part in g[:2] if part) + (
                f" touched {json.dumps(g[2])}" if g[2] != other[2] else "")
            refused = f"statement refused with {error}, " if error else ""
            key_refused = f"statement refused with {key[0]}, " if key[0] else ""
            notes.append(f"{method} {name}: {refused}{said(grade_, wanted)}; key: {key_refused}{said(wanted, grade_)}")
            compared.add((method, name))
    for folder in sorted(path for mode in MODES for path in directory.glob(f"{mode}/*") if path.is_dir()):
        method, name = folder.parent.name, folder.name
        if not (folder / "truth.json").is_file():
            notes.append(f"{method} {name}: the drive did not finish, there is no truth.json")
        found = set()
        for file in ("truth.json", "raw-execution.json"):
            value = load(folder / file)
            if isinstance(value, dict):
                found |= sqlstates(value)
        unplanned = sorted(map(str, found - PLANNED_ERRORS.get(name, set())))
        if unplanned and (method, name) not in compared:
            notes.append(f"{method} {name}: SQL error {', '.join(unplanned)} that the plan does not have")
    return notes


def observed(folder):
    """(SQLSTATE, verdict, reason, touched) of one run, or None when it was not driven."""
    truth = load(folder / "truth.json")
    if not isinstance(truth, dict):
        return None
    report = load(folder / "report.json")
    if not isinstance(report, dict) or report.get("attempt") != truth.get("attempt"):
        report = {"verdict": "no report"}
    return (truth.get("error"), report.get("verdict"), report.get("reason"), report.get("touched"))


def grade(directory, head, host, references=None):
    run = Run(directory, head, host)
    run.read, artifacts = read_ahead(directory)
    attempts = [truth["attempt"] for path in directory.glob("*/*/truth.json") if (truth := load(path))]
    if len(attempts) != len(set(attempts)):
        raise ValueError("two runs name the same attempt")
    methods = {mode: {"k_verdicts": {case: run.k(mode, case) for case in K_CASES}, "negative_verdicts": {}}
               for mode in METHODS}
    for mode in ("log", "key"):
        negative = methods[mode]["negative_verdicts"]
        negative.update(N21=run.n21(mode), N23=run.n23(mode))
        if mode == "key":
            negative.update(N17=run.n17(mode), N22=run.n22(mode))
    log, key = methods["log"]["negative_verdicts"], methods["key"]["negative_verdicts"]

    # A check says the case was run and judged. A ledger that loses is removed by its own
    # negative verdicts; only the product's log path, or a case only ledgers have, fails S006 here.
    def judged(wanted, *values, fails=()):
        if any(got in VERDICTS and got != wanted for got in fails):
            return "mismatch"
        return "match" if all(got in VERDICTS for got in values) else "pending"

    checks = dict.fromkeys(CHECKS, "pending")
    checks.update(
        prior_gates=run.prior_gates(methods, references),
        undo=run.undo(methods["key"], references),
        N17=judged("UNKNOWN", key["N17"]), N22=judged("FAIL", key["N22"]),
        N21=judged("FAIL", log["N21"], key["N21"], fails=[log["N21"]]),
        N23=judged("FAIL", log["N23"], key["N23"], fails=[log["N23"]]),
        G09=run.g09(), G10=run.g10(), ledger_protections=run.protections(), commit_before_result=run.kill(),
        R4=run.recorded("r4", ["K01", "K02", "K03", "K04", "K05"]), R6=run.recorded("r6", ["K01", "K02"]))
    if set(NOT_RUN) - set(NOT_RUN_FOLDERS):
        raise ValueError("only G09 and R6 can be declared not run")
    for name, declared in NOT_RUN.items():
        # With any file of its own in the root, the check is judged as any other.
        if not any(path.is_file() for path in (directory / NOT_RUN_FOLDERS[name]).rglob("*")):
            checks[name] = "not run"
            run.notes.append(f"{name}: {declared['reason']} ({declared['date']})")
    run.notes += remarks(directory)
    return {"format": "tyn-s006-oracle/1", "sha": head, "host_facts_sha256": host, "artifacts": artifacts,
            "checks": checks, "methods": methods, "notes": run.notes,
            "choice": (references or {}).get("choice")}


def main(arguments):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="action", required=True)
    one = commands.add_parser("drive")
    one.add_argument("method", choices=[*MODES, "rowbranch", "undo"])
    one.add_argument("scenario")
    one.add_argument("dir", type=pathlib.Path)
    one.add_argument("--db", required=True)
    one.add_argument("--ledger")
    one.add_argument("--function")
    one.add_argument("--command")
    one.add_argument("--ack-timeout", type=float)
    one.add_argument("--build")
    one.add_argument("--writer", default="tyn_agent")
    whole = commands.add_parser("build")
    whole.add_argument("dir", type=pathlib.Path)
    whole.add_argument("--references", type=pathlib.Path)
    for command in (one, whole):
        command.add_argument("--host-facts", type=pathlib.Path, required=True)
    options = parser.parse_args(arguments)
    try:
        if options.action == "drive":
            drive(options)
            return 0
        references = json.loads(options.references.read_text()) if options.references else None
        result = grade(options.dir.resolve(), clean_head(), facts_digest(options.host_facts), references)
        (options.dir / "oracle.json").write_text(json.dumps(result, indent=1))
        print(json.dumps({"checks": result["checks"], "notes": result["notes"]}))
        return 0
    except check.UsageError as error:
        print(f"receipts.py: {error}", file=sys.stderr)
        return 2
    except (OSError, ValueError, KeyError, TypeError, RuntimeError, subprocess.SubprocessError) as error:
        print(f"receipts.py: {type(error).__name__}: {error}", file=sys.stderr)
        return 4


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(4))
    sys.exit(main(sys.argv[1:]))
