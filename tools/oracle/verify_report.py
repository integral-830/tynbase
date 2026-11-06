"""Answer the S006 report verification requests: python3 tools/oracle/verify_report.py DIR

Runs on the measured host as the cell's user. It compares a captured report with what it reads
from the sealed clone itself, as the read-only role tyn_verifier.

It answers match or mismatch only when every check could run. Otherwise it writes nothing and
the leg stays pending. It answers only for scripts that do nothing but UPDATE non-key columns:
a key that was inserted, deleted or moved could leave no trace in the clone.

Not checked: the order and number of row events, timing values, a second login that wrote and
left no difference. For rows the trial rewrote, the before values come from the before-export;
public.orders status is also recomputed from the fixture seed by the rule of
fixtures/orders/generate.py (7, 8 and 9 are fixed).
"""
import concurrent.futures
import hashlib
import json
import os
import pathlib
import re
import subprocess
import sys
import time

FORMAT = "tyn-s006-report-verification/1"
BINDING = ("run_id", "attempt", "report_sha256", "mode", "sha", "host_facts_sha256")
MODES = ("log", "key", "append", "summary")
PROFILES = ("P1", "P1D-1", "P1D-8", "hot_key", "wide_rows", "unrelated_writes")
TABLES = {"orders": ["id", "status", "pad"], "s006_unrelated": ["id", "status"]}
USER = "tyn_verifier"
SCHEMA = "public"


class NoAnswer(Exception):
    """A check cannot run. It says nothing about the method."""


def require(condition, why):
    if not condition:
        raise NoAnswer(why)


def read(path, digest=None):
    require(path.is_file() and not path.is_symlink(), f"{path.name} is missing or a link")
    data = path.read_bytes()
    require(digest is None or hashlib.sha256(data).hexdigest() == digest, f"{path.name} has another digest")
    return data


def psql(connection):
    """A query function: SQL in, output lines out, one at a time."""
    command = ["psql", "-XqAtw", "-v", "ON_ERROR_STOP=1", "-h", connection["socket_dir"],
               "-p", str(int(connection["port"])), "-U", USER, "-d", connection["database"], "-c"]
    environment = {name: value for name, value in os.environ.items() if not name.startswith("PG")}

    def query(sql):
        process = subprocess.Popen([*command, sql], stdout=subprocess.PIPE, encoding="utf-8", env=environment)
        try:
            for line in process.stdout:
                yield line.rstrip("\n")
            require(process.wait(timeout=30) == 0, "a query on the clone failed")
        finally:
            process.kill()
            process.wait()
    return query


def one(query, sql):
    lines = list(query(sql))
    require(len(lines) == 1, "a query returned no single row")
    return json.loads(lines[0])


ESCAPES = {"b": "\b", "f": "\f", "n": "\n", "r": "\r", "t": "\t", "v": "\v", "\\": "\\"}


def fields(line):
    """One line of COPY text format."""
    return [None if field == "\\N" else re.sub(r"\\(.)", lambda m: ESCAPES.get(m[1], m[1]), field)
            for field in line.split("\t")]


# The driver's form: the update, with a check of the number of rows it changed.
COUNTED = (r"(?is)with\s+changed\s+as\s*\(\s*(update\s+public\..+?)\s+returning\s+1\s*\)\s*"
           r"select\s+1\s*/\s*\(\s*count\(\*\)\s*=\s*\d+\s*\)\s*::\s*integer\s+from\s+changed")


def balanced(text):
    """No closing parenthesis ends more than the text opened, so it cannot leave its own."""
    depth = 0
    for char in text:
        depth += (char == "(") - (char == ")")
        if depth < 0:
            return False
    return depth == 0


def set_clause(text):
    """What precedes the first "where" outside parentheses, or None without one."""
    for word in re.finditer(r"(?i)\bwhere\b", text):
        head = text[:word.start()]
        if head.count("(") == head.count(")"):
            return head
    return None


def only_updates(script):
    """True when no statement can insert, delete or move a key."""
    # pgbench meta commands: only these two cannot touch the database or the host.
    text = "\n".join(line for line in script.splitlines() if not re.match(r"\s*\\(set|sleep)\s", line))
    if '"' in text or "/*" in text or "$" in text or "\\" in text:
        return False
    # One pass, so that "--" inside a string hides nothing and an apostrophe in a comment opens none.
    text = re.sub(r"'[^']*'|--[^\n]*", lambda m: "''" if m[0][0] == "'" else "", text)
    for statement in filter(None, (part.strip() for part in text.split(";"))):
        if re.fullmatch(r"(?i)begin|commit|end", statement):
            continue
        counted = re.fullmatch(COUNTED, statement)
        if counted:
            statement = counted[1]
        update = re.fullmatch(r"(?is)update\s+[a-z0-9_.]+\s+set\s+(.+)", statement)
        clause = set_clause(update[1]) if update else None
        # A column list on the left, "(id, status) = ...", is not understood and so refused.
        if (not clause or not balanced(statement) or clause.lstrip().startswith("(")
                or re.search(r"(?i)(^|,)\s*\(?\s*id\s*[=,)]", clause)):
            return False
    return True


def encode_key(type_oid, text):
    raw = text.encode()
    return (type_oid.to_bytes(4, "big") + len(raw).to_bytes(4, "big") + raw).hex()


def expected_status(seed, key):
    if key in (7, 8):
        return "0"
    return None if key == 9 else str(hashlib.sha512(f"{seed}:{key}".encode()).digest()[0] % 4)


def observe_table(query, folder, request, name):
    """Return (oid, {encoded key: (before row, sealed row)}) for every row the trial rewrote."""
    columns = TABLES[name]
    shape = one(query, "SELECT json_build_object('oid', c.oid::int8, 'columns', (SELECT json_agg(json_build_array("
                       "a.attname, a.atttypid::int8) ORDER BY a.attnum) FROM pg_attribute a WHERE a.attrelid = c.oid "
                       f"AND a.attnum > 0 AND NOT a.attisdropped)) FROM pg_class c WHERE c.oid = '{SCHEMA}.{name}'::regclass;")
    require([column for column, _ in shape["columns"]] == columns, f"{name} has other columns")
    export = request["before_export"][name]
    path = pathlib.Path(export["path"])
    path = path if path.is_absolute() else folder / path
    before = read(path, export["sha256"]).decode().split("\n")
    require(before.pop() == "" and len(before) == export["rows"] == request["rows"][name],
            f"the before-export of {name} is not whole")
    boundary = int(request["clone_start"]["next_xid"]) % 2**32
    rewritten, count = {}, 0
    sql = f"COPY (SELECT xmin, {', '.join(columns)} FROM {SCHEMA}.{name} ORDER BY id) TO STDOUT;"
    for count, line in enumerate(query(sql), 1):
        xmin, row = line.split("\t", 1)
        require(count <= len(before), f"{name} has more rows than before")
        old = before[count - 1]
        # IDs 1 and 2 are special and old. Otherwise "not before the boundary" in 32-bit circular order.
        new = int(xmin) >= 3 and (int(xmin) - boundary) % 2**32 < 2**31
        if not new:
            require(row == old, f"{name} differs from the before-export in a row the trial did not write")
            continue
        was, now = fields(old), fields(row)
        require(was[0] == now[0], f"{name} lost or gained a key")
        if name == "orders":
            require(was[1] == expected_status(request["fixture_seed"], int(was[0])),
                    "the before-export is not the fixture")
        require(any(first <= int(now[0]) <= last for first, last in request["policy"][f"{SCHEMA}.{name}"]["allowed_ids"]),
                f"{name} has a write outside what the script declares")
        rewritten[encode_key(shape["columns"][0][1], now[0])] = (was, now)
    require(count == len(before), f"{name} has fewer rows than before")
    return shape["oid"], rewritten


def observe(query, folder, request):
    """What the sealed clone shows: {(relation oid, encoded key): (before row, sealed row)}."""
    identity = one(query, "SELECT json_build_object('system_identifier', system_identifier::numeric + CASE WHEN "
                          "system_identifier < 0 THEN 18446744073709551616 ELSE 0 END, 'database', current_database(), "
                          "'data_directory', CASE WHEN pg_has_role('pg_read_all_settings', 'USAGE') "
                          "THEN current_setting('data_directory') END, "
                          "'server_start_us', (extract(epoch FROM pg_postmaster_start_time()) * 1000000)::bigint) "
                          "FROM pg_control_system();")
    wanted = request["connection"]["live_identity"]
    require(identity.keys() == wanted.keys() and all(str(identity[k]) == str(wanted[k]) for k in identity),
            "the server is not the clone of the request")
    busy = one(query, "SELECT (SELECT count(*) FROM pg_stat_activity WHERE usename = 'tyn_agent') + "
                      "(SELECT count(*) FROM pg_prepared_xacts WHERE database = current_database());")
    require(busy == 0, "a writer session or a prepared transaction remains")
    needed = TABLES if request["profile"] == "unrelated_writes" else ["orders"]
    require(all(name in request["before_export"] for name in needed), "a before-export is missing")
    found = {}
    for name in TABLES:
        if name not in request["before_export"]:
            continue
        start = request["clone_start"]["tables"][f"{SCHEMA}.{name}"]
        now = one(query, "SELECT json_build_object('n_tup_ins', n_tup_ins, 'n_tup_del', n_tup_del) "
                         f"FROM pg_stat_user_tables WHERE relid = '{SCHEMA}.{name}'::regclass;")
        require(all(now[k] == start[k] for k in now), f"{name} has inserts or deletes, whose keys cannot be seen")
        oid, rows = observe_table(query, folder, request, name)
        found.update({(oid, key): pair for key, pair in rows.items()})
    require(found, "the clone shows no write at all")
    return found


def reported(report, mode):
    """The report's facts by (relation oid, encoded key)."""
    hex_name = "key" if mode == "log" else "encoded"
    pair = lambda item: (item["relation"], item[hex_name])
    images = [(pair(item) if mode == "log" else pair(item["key"]), (item["first"], item["last"]))
              for item in report["keys"]]
    lists = {name: [pair(item) for item in report[name]] for name in ("touched", "differences", "unchanged_touched")}
    return images, lists


def judge(report, mode, found):
    """[(check name, "match" or "mismatch")] for one report against the observed rows."""
    # An incomplete capture states nothing to verify: neither match nor mismatch.
    require(mode == "log" or report["capture_status"] == "complete", "the capture is incomplete")
    require(mode != "log" or report.get("reducer_status") != "not_run", "the report holds no reduced facts")
    images, lists = reported(report, mode)
    changed = {key for key, (was, now) in found.items() if was != now}
    wanted = {"touched": set(found), "differences": changed, "unchanged_touched": set(found) - changed}
    checks = [(name, len(lists[name]) == len(keys) and set(lists[name]) == keys) for name, keys in wanted.items()]
    values = dict(images)
    checks.append(("keys", len(images) == len(found) and values.keys() == found.keys()))
    # keys[] holds complete values: a marker in place of one is not the value.
    checks.append(("values", all(list(values.get(key, ())) == list(rows) for key, rows in found.items())))
    return [(name, "match" if good else "mismatch") for name, good in checks]


def publish(folder, name, value):
    part = folder / f".{name}.part"
    part.write_text(json.dumps(value))
    os.replace(part, folder / name)
    return hashlib.sha256((folder / name).read_bytes()).hexdigest()


def verify(folder, connect=psql):
    """Answer one request. Raises NoAnswer, and then nothing is written."""
    require(not folder.is_symlink(), "the folder is a link")
    request = json.loads(read(folder / "request.json"))
    binding = {name: request[name] for name in BINDING}
    mode = request["mode"]
    require(request["attempt"] == folder.name and mode in MODES and request["profile"] in PROFILES
            and request["case"] is None, "the request is not one this verifier knows")
    report = json.loads(read(folder / "report.json", request["report_sha256"]))
    if mode == "log":
        require(report["format"] == "tyn-capture/1" and report["attempt"] == request["attempt"]
                and {k: report[k] for k in request["seed"]} == request["seed"], "the report is of another trial")
        require(report["script_status"] == "completed" and report["agent_sessions_gone_at_seal"] is True
                and report["prepared_empty_at_seal"] is True, "the trial did not end cleanly")
    else:
        require(report["format"] == "tyn-rival-facts/1" and report["mode"] == mode, "the report is of another mode")
    digests = {script["sha256"] for script in request["scripts"]}
    names = ["work.sql"] + ["unrelated-work.sql"] * (request["profile"] == "unrelated_writes")
    for name in names:
        script = read(folder / name)
        require(hashlib.sha256(script).hexdigest() in digests, f"{name} is not the script of the request")
        require(only_updates(script.decode()), f"{name} can do more than update rows in place")
    require(request["connection"]["user"] == USER, "the login is not the verifier role")
    found = observe(connect(request["connection"]), folder, request)
    checks = judge(report, mode, found)
    status = "mismatch" if any(result == "mismatch" for _, result in checks) else "match"
    truth = publish(folder, "truth.json", {**binding, "status": "complete", "observations": [
        {"relation": oid, "key": key, "before": was, "sealed": now} for (oid, key), (was, now) in found.items()]})
    transcript = publish(folder, "transcript.json", {
        **binding, "truth_sha256": truth, "status": status,
        "checks": [{"name": name, "status": result} for name, result in checks]})
    publish(folder, "oracle.json", {"format": FORMAT, **binding, "status": status,
                                    "artifacts": {"truth.json": truth, "transcript.json": transcript}})
    return status


def answer(folder):
    try:
        return folder.name, verify(folder)
    except NoAnswer as reason:
        return folder.name, f"no answer: {reason}"
    except Exception as error:  # an unexpected input or error is never a finding
        return folder.name, f"no answer: {type(error).__name__}"


def main(argv):
    if len(argv) != 1 or not pathlib.Path(argv[0]).is_dir():
        print("usage: verify_report.py DIR", file=sys.stderr)
        return 2
    root, asked = pathlib.Path(argv[0]).resolve(), set()
    with concurrent.futures.ProcessPoolExecutor(8) as pool:
        running = set()
        while True:
            for request in root.glob("*/request.json"):
                folder = request.parent
                if folder not in asked and not (folder / "oracle.json").exists():
                    asked.add(folder)
                    running.add(pool.submit(answer, folder))
            for done in [task for task in running if task.done()]:
                running.remove(done)
                print(*done.result(), flush=True)
            time.sleep(0.2)


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv[1:]))
    except KeyboardInterrupt:
        sys.exit(4)
