#!/usr/bin/env python3
"""The S005 correctness checks that need only a PostgreSQL server.

Usage: ci/run accept S005 --postgres [--pg-bin DIR] [--previous SHA]

The log path reads a pgoutput slot and runs the product's decoder and reducer. The ledger path
runs the same script on a second server with the key ledger of sql/controls. Nothing here uses
ZFS or is timed, so no card condition that asks for a measured host is closed.
--previous names the accepted earlier build whose K01 and K02 are rerun.
"""

import argparse
import contextlib
import json
import os
import platform
import subprocess
import sys
import tempfile
import time
import tomllib
import uuid
from pathlib import Path

from accept import EXIT, ROOT, earlier_build_refusal, previous_build, run_server_command, seal
from accept_s002 import ZFS_DUE, clean_head
from accept_s003 import write
from accept_s004 import (CASES, FAULTS, check_case, fixture, initial_rows, reduce_matches, sha,
                         verified_rows, verify_sql)
from accept_s004_checks import (FUTURE, LATER, cargo_env, cargo_tool, check_g04, check_reducer_undo, conditions, not_measured,
                                run_conformance)

UNDO = ("K01", "K02")
LABELS = (*CASES, "G04")
# The reducer that keeps the old image of the latest change. K02 must fail on it.
MUTANT = (("            Some(_) => None,\n            None => Some(before.clone()),",
           "            Some(_) => Some(before.clone()),\n            None => Some(before.clone()),"),
          ("Entry::Occupied(mut slot) => slot.get_mut().1 = last,",
           "Entry::Occupied(mut slot) => *slot.get_mut() = (first, last),"))
SEED = {"seed_id": "plain-postgres", "manifest_digest": "none"}


def mutate(source):
    for old, new in MUTANT:
        if source.count(old) != 1:
            raise ValueError("the reducer no longer has the line this check removes")
        source = source.replace(old, new)
    return source


def command(arguments, **options):
    return subprocess.run([str(a) for a in arguments], check=True, capture_output=True, timeout=600, **options).stdout


def psql(database, text, user="postgres"):
    return command(["psql", "-XqAtw", "-v", "ON_ERROR_STOP=1", "-U", user, "-d", database, "-c", text]).decode().strip()


def run_file(database, path, user="postgres"):
    return command(["psql", "-XqAtw", "-v", "ON_ERROR_STOP=1", "-U", user, "-d", database, "-f", path]).decode()


def run_script(database, path, timed, controller="postgres"):
    """The case script as the restricted writer. A timed client is killed in its sleep, as a cell does."""
    if not timed:
        run_file(database, path, "tyn_agent")
        return
    client = subprocess.Popen(["psql", "-XqAtw", "-U", "tyn_agent", "-d", database, "-v", "ON_ERROR_STOP=1",
                               "-f", str(path)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    ask = lambda text: psql(database, text, controller)
    writer = f"FROM pg_stat_activity WHERE datname='{database}' AND usename='tyn_agent'"
    try:
        time.sleep(5)
        if client.poll() is not None or ask(f"SELECT count(*)=1 AND bool_and(wait_event='PgSleep') {writer}") != "t":
            raise ValueError("the timed script did not reach its sleep")
    finally:
        client.kill()
        client.wait()
    ask(f"SELECT pg_cancel_backend(pid) {writer}")
    for _ in range(300):
        if ask(f"SELECT count(*) {writer}") == "0":
            return
        time.sleep(0.1)
    raise ValueError("the timed client backend did not end")


def make_template(initial, work):
    """The three case rows of the frozen fixture and some rows no case touches."""
    rows = ",".join(f"({k},{'NULL' if status is None else status},'{pad}')" for k, status, pad in initial.values())
    psql("postgres", "CREATE ROLE tyn_agent LOGIN")
    psql("postgres", "CREATE DATABASE tyn_template")
    setup = work / "setup.sql"
    setup.write_text("CREATE SCHEMA tyn_scratch;\n"
                     "CREATE TABLE public.orders(id bigint PRIMARY KEY, status integer, pad text);\n"
                     "ALTER TABLE public.orders REPLICA IDENTITY FULL;\n"
                     f"INSERT INTO public.orders VALUES {rows};\n"
                     "INSERT INTO public.orders SELECT g, 0, repeat('x', 100) FROM generate_series(1000, 1999) g;\n"
                     "GRANT SELECT, INSERT, UPDATE, DELETE ON public.orders TO tyn_agent;\n")
    run_file("tyn_template", setup)
    return int(psql("tyn_template", "SELECT 'public.orders'::regclass::oid"))


def case_script(label):
    if label != "G04":
        return ROOT / "fixtures/kcases" / f"{label.lower()}.sql"
    folder = ROOT / "fixtures/gcases/G04"
    return folder / json.loads((folder / "expected.json").read_text())["transaction"]["script"]


def log_case(label, work, oid):
    """One trial between OPEN and SEAL. Leaves the raw slot read, the final rows and the WAL text."""
    database = f"tyn_{label.lower()}"
    psql("postgres", f"CREATE DATABASE {database} TEMPLATE tyn_template")
    psql(database, "CREATE PUBLICATION tyn_all FOR TABLE public.orders")
    c0 = psql(database, f"SELECT lsn FROM pg_create_logical_replication_slot('{database}', 'pgoutput')")
    verify = work / "verify.sql"
    verify.write_text(verify_sql(True))
    unaffected = verified_rows(run_file(database, verify), True)[1]
    psql(database, "SELECT pg_logical_emit_message(true, 'tyn', 'open')")
    run_script(database, case_script(label), label in FAULTS)
    psql(database, "SELECT pg_logical_emit_message(true, 'tyn', 'seal')")
    copy = command(["psql", "-XqAtw", "-v", "ON_ERROR_STOP=1", "-d", database, "-c",
                    f"COPY (SELECT data FROM pg_logical_slot_peek_binary_changes('{database}', NULL, NULL, "
                    "'proto_version', '1', 'publication_names', 'tyn_all', 'messages', 'true', 'binary', 'false')) "
                    "TO STDOUT (FORMAT binary)"])
    (work / f"{label}.copy").write_bytes(copy)
    verify.write_text(verify_sql(False))
    verification = run_file(database, verify)
    locator = psql(database, "SELECT concat_ws('/', COALESCE(NULLIF(c.reltablespace,0), d.dattablespace), d.oid, "
                             f"pg_relation_filenode(c.oid)) FROM pg_class c, pg_database d WHERE c.oid={oid} "
                             "AND d.datname=current_database()")
    psql(database, f"SELECT pg_drop_replication_slot('{database}')")
    return {"c0": c0, "unaffected": unaffected, "verification": verification,
            "wal_relations": [{"oid": oid, "locator": locator}]}


def decode(binary, work, label, trial, tables):
    """The product's decoder, and its reducer unless `tables` is `-`, over the saved slot read."""
    capture = json.loads(command([binary, "cell", "drill", "decode-capture", work / f"{label}.copy", tables]))
    commits = [frame["end_lsn"] for frame in capture["frames"] if frame["kind"] == "commit"]
    capture.update(SEED, c0=trial["c0"], seal_end=commits[-1], wal_relations=trial["wal_relations"])
    return capture


def wal_text(trial, end):
    try:
        return command([Path(os.environ["PG_BIN"]) / "pg_waldump", "-p", Path(os.environ["TYN_PG_DATA"]) / "pg_wal",
                        "-s", trial["c0"], "-e", end, "--bkp-details"], env={**os.environ, "LC_ALL": "C"}).decode()
    except (subprocess.SubprocessError, OSError):
        return None  # the WAL check then stays pending


def log_server(work, binary):
    traces = fixture("S004")["application_transactions"]["expected"]
    reduced = fixture("S005")["k_cases"]
    initial = initial_rows(fixture("S002")["fixture"])
    record = json.loads((ROOT / "fixtures/gcases/G04/expected.json").read_text())
    oid = make_template(initial, work)
    tables = work / "tables.json"
    tables.write_text(json.dumps([orders_table(oid)]))
    results = {"oid": oid, "cases": {}, "undo": {}}
    for label in LABELS:
        receipt = results["cases"][label] = {"case": label, "status": "unfinished"}
        try:
            trial = log_case(label, work, oid)
            capture = decode(binary, work, label, trial, tables)
            wal = wal_text(trial, capture["seal_end"])
            write(work / f"{label}.capture.json", capture)
            seed = {**SEED, "start_position": trial["c0"]}
            if label == "G04":
                check_g04(receipt, capture, trial["verification"], wal, oid, initial, trial["unaffected"], seed, record)
            else:
                check_case(receipt, capture, trial["verification"], wal, oid, traces, reduced, initial,
                           trial["unaffected"], seed)
            if label in UNDO:
                undone = results["undo"][label] = {"case": label, "status": "unfinished"}
                check_reducer_undo(undone, decode(binary, work, label, trial, "-"), trial["verification"], wal, oid,
                                   initial, trial["unaffected"], seed, traces[label])
        except (OSError, ValueError, KeyError, TypeError, IndexError, AssertionError, subprocess.SubprocessError) as error:
            receipt["reason"] = f"incomplete ({type(error).__name__})"
        write(work / "log.json", results)


def ledger_server(work):
    """The same scripts under the append ledger, on a server without logical decoding."""
    initial = initial_rows(fixture("S002")["fixture"])
    oid = make_template(initial, work)
    scratch = psql("tyn_template", "SELECT 'tyn_scratch'::regnamespace::oid")
    command(["psql", "-XqAtw", "-v", "ON_ERROR_STOP=1", "-d", "tyn_template", "-v", f"scratch_schema_oid={scratch}",
             "-f", ROOT / "sql/controls/append.sql"])
    results = {}
    for label in LABELS:
        database = f"tyn_{label.lower()}"
        try:
            psql("postgres", f"CREATE DATABASE {database} TEMPLATE tyn_template")
            run_script(database, case_script(label), label in FAULTS)
            results[label] = read_ledger(lambda text: psql(database, text),
                                         lambda text: psql(database, text, "tyn_agent"))
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            results[label] = {"complete": False, "reason": f"incomplete ({type(error).__name__})"}
        write(work / "ledger.json", results)


def read_ledger(ask, write_as_agent):
    """What the append ledger of the orders table kept, and whether it is still keeping."""
    table = ask("SELECT ledger_oid::regclass FROM tyn_capture.relations "
                "WHERE relation_oid='public.orders'::regclass")
    gaps = ask("SELECT (SELECT count(*) FROM tyn_capture.gaps) + (SELECT count(*) FROM tyn_capture.coverage_gaps)")
    records = json.loads(ask(
        "SELECT coalesce(json_agg(json_build_array(image_kind, CASE WHEN image_kind IN ('old','new') THEN "
        "json_build_array((image).id::text, (image).status::text, (image).pad) ELSE '[]'::json END) "
        f"ORDER BY sequence), '[]') FROM {table}"))
    # An empty ledger counts only if a later write still lands in it.
    write_as_agent("UPDATE public.orders SET status = status WHERE id = (SELECT min(id) FROM public.orders)")
    live = int(ask(f"SELECT count(*) FROM {table}")) > len(records)
    return {"complete": gaps == "0", "live": live, "records": records}


def key_server(work):
    """The same scripts under the key ledger, on a server without logical decoding."""
    initial = initial_rows(fixture("S002")["fixture"])
    oid = make_template(initial, work)
    scratch = psql("tyn_template", "SELECT 'tyn_scratch'::regnamespace::oid")
    command(["psql", "-XqAtw", "-v", "ON_ERROR_STOP=1", "-d", "tyn_template", "-v", f"scratch_schema_oid={scratch}",
             "-f", ROOT / "sql/controls/key.sql"])
    results = {}
    for label in LABELS:
        database = f"tyn_{label.lower()}"
        try:
            psql("postgres", f"CREATE DATABASE {database} TEMPLATE tyn_template")
            run_script(database, case_script(label), label in FAULTS)
            verify = work / "verify.sql"
            verify.write_text(verify_sql(False))
            results[label] = read_keys(lambda text: psql(database, text), lambda: run_file(database, verify))
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            results[label] = {"complete": False, "reason": f"incomplete ({type(error).__name__})"}
        write(work / "keys.json", results)


def read_keys(ask, verification):
    """The keys the key ledger kept and the final rows, both read by this runner."""
    table = ask("SELECT ledger_oid::regclass FROM tyn_capture.relations WHERE relation_oid='public.orders'::regclass")
    gaps = ask("SELECT (SELECT count(*) FROM tyn_capture.gaps) + (SELECT count(*) FROM tyn_capture.coverage_gaps)")
    keys = json.loads(ask(f"SELECT coalesce(json_agg(DISTINCT k1::text), '[]') FROM {table}"))
    return {"complete": gaps == "0", "keys": keys, "rows": verified_rows(verification())[0]}


def key_parity(capture, oid, initial, ledger):
    """Whether the log gives the facts the key ledger gives: seed row, final row and written keys."""
    if not (capture and ledger.get("complete")):
        return "pending"
    final = {row[0]: row for row in ledger["rows"]}
    keys = set(ledger["keys"])
    facts = {"differences": {}, "touched": sorted(keys, key=int), "unchanged_touched": []}
    for key in facts["touched"]:
        first, last = initial.get(key), final.get(key)
        if first == last:
            facts["unchanged_touched"].append(key)
        else:
            facts["differences"][key] = ["absent" if row is None else "null" if row[1] is None else f"int4:{row[1]}"
                                         for row in (first, last)]
    return "match" if reduce_matches(capture, oid, initial, final, keys, facts) else "mismatch"


def parity(capture, ledger, reduce):
    """Whether the product's reducer gives the same facts from the log and from the ledger of the same script.

    `reduce` puts ledger records through that reducer. The relation is the one the log side names."""
    if not (capture.get("frames") and isinstance(capture.get("keys"), list)):
        return "pending"
    if not (ledger.get("complete") is True and ledger.get("live") is True
            and isinstance(ledger.get("records"), list)):
        return "pending"
    try:
        other = reduce(ledger["records"])
        def facts(side):
            keys = sorted((entry["key"], json.dumps([entry["first"], entry["last"]])) for entry in side["keys"])
            return [keys, *(sorted(entry["key"] for entry in side[name])
                            for name in ("differences", "touched", "unchanged_touched"))]
        return "match" if facts(capture) == facts(other) else "mismatch"
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        return "pending"


KEY_READS = "by this runner, not by the product's reducer"


def both(append, key):
    """One case of capture_mode_parity. A match needs both ledgers, so the key ledger alone never gives one."""
    return {"append": append, "key": key, "status": combined((append, key))}


def ledger_reducer(binary, work, label, oid):
    """The product's reducer over ledger records, for `parity`."""
    def reduce(records):
        tables, ledger = work / "tables.json", work / f"{label}.ledger.json"
        tables.write_text(json.dumps([orders_table(oid)]))
        write(ledger, {"format": "tyn-append-ledger/1", "relation": oid,
                       "columns": [["id", 20], ["status", 23], ["pad", 25]], "records": records})
        return json.loads(command([binary, "cell", "drill", "reduce-ledger", ledger, tables]))
    return reduce


def orders_table(oid):
    return {"schema": "public", "name": "orders", "object_id": oid, "key_columns": ["id"], "identity": "full",
            "eligible": True, "reason": None, "partition_root": None, "widest_row_bytes": 0,
            "converted_from_unlogged": False}


def run_ledger_parity(binary, options, work, captures, log_g04, oid, entry):
    """On a ZFS host: each K script again on a branch of the append-ledger seed, against the log captures."""
    from accept_s004_drills import TRIGGER_SEEDS, attempt, seed_manifest, session

    @contextlib.contextmanager
    def branch(mode, label):
        """A branch of one trigger seed after the case script ran on it."""
        receipt = entry["branches"][f"{mode} {label}"] = {}
        with session(binary, options, TRIGGER_SEEDS[mode], mode, receipt) as runner:
            kept = dict(os.environ)
            os.environ.update(PGHOST=receipt["socket"], PATH=f"{options.pg_bin}{os.pathsep}{kept['PATH']}",
                              PGPORT=runner("-c", "SHOW port").strip())
            try:
                run_script(options.database, case_script(label), label in FAULTS, "tyn_control")
            finally:
                os.environ.clear()
                os.environ.update(kept)
            yield runner

    def action():
        seeds, cases = {mode: TRIGGER_SEEDS[mode] for mode in ("append", "key")}, {}
        entry.update(seeds=seeds, cases=cases, branches={}, key_ledger_reads=KEY_READS)
        for seed in seeds.values():
            seed_manifest(seed, "trigger")
        work.mkdir(mode=0o700, exist_ok=True)
        verify = work / "verify.sql"
        verify.write_text(verify_sql(False))
        initial = initial_rows(fixture("S002")["fixture"])
        captures["G04"] = log_g04()  # the K loop captured the others
        for label in LABELS:
            capture = captures.get(label, {})
            with branch("append", label) as runner:
                ledger = read_ledger(lambda text: runner("-c", text).strip(),
                                     lambda text: runner("-c", text, as_agent=True))
            append = parity(capture, ledger, ledger_reducer(binary, work, label, oid))
            if append == "mismatch":
                entry["status"] = "mismatch"  # kept if a later step raises
            with branch("key", label) as runner:
                ledger = read_keys(lambda text: runner("-c", text).strip(), lambda: runner("-f", verify))
            cases[label] = both(append, key_parity(capture, oid, initial, ledger))
            if cases[label]["status"] == "mismatch":
                entry["status"] = "mismatch"
        entry["status"] = combined(case["status"] for case in cases.values())
        if entry["status"] == "match":
            entry.pop("reason", None)

    attempt(entry, action)


def combined(states):
    states = list(states)
    return ("mismatch" if "mismatch" in states else
            "match" if states and set(states) == {"match"} else "pending")


def mutant_check(directory, work, head, oid):
    """Build the reducer with the check removed and reduce the K02 slot read again."""
    tree = directory / "mutant"
    command(["git", "worktree", "add", "--detach", tree, head], cwd=ROOT)
    try:
        source = tree / "crates/tyn-core/src/reduce.rs"
        source.write_text(mutate(source.read_text()))
        binary = build(tree, directory / "mutant-target")
        capture = json.loads(command([binary, "cell", "drill", "decode-capture", work / "K02.copy",
                                      work / "tables.json"]))
    finally:
        command(["git", "worktree", "remove", "--force", tree], cwd=ROOT)
    initial = initial_rows(fixture("S002")["fixture"])
    stored = json.loads((work / "K02.capture.json").read_text())
    capture.update({name: stored[name] for name in ("c0", "seal_end")})
    expected = fixture("S005")["k_cases"]["K02"]
    # The final rows the unchanged reducer reported for K02 and was checked on.
    final = {state["last"][0]: state["last"] for state in stored["keys"] if state["last"] is not None}
    failed = not reduce_matches(capture, oid, initial, final, set(expected["touched"]), expected)
    return {"status": "match" if failed else "mismatch", "case": "K02"}


def build(tree, target):
    version = tomllib.loads((ROOT / "versions.toml").read_text())["rust"]["version"]
    command([*cargo_tool(version), "build", "--release", "--locked", "-p", "tyn-cli", "--features",
             "acceptance-drills", "--target-dir", target], cwd=tree, env=cargo_env())
    return Path(target) / "release/tynbase"


def read(path):
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError):
        return {}


def postgres_run(options):
    pins = tomllib.loads((ROOT / "versions.toml").read_text())
    try:
        head = clean_head()
        found = command([options.pg_bin / "postgres", "--version"]).decode().split()[2]
        if (found, platform.python_version()) != (pins["postgresql"]["version"], pins["python"]["version"]):
            raise ValueError("PostgreSQL or Python is not the pin")
        refusal = options.previous and earlier_build_refusal(options.previous, "S005")
        if refusal:
            raise ValueError(refusal)
    except (OSError, ValueError, IndexError, subprocess.SubprocessError) as error:
        print(f"accept S005: {error}", file=sys.stderr)
        return EXIT["usage"]
    folder = ROOT / "tests/results/S005" / uuid.uuid4().hex
    folder.mkdir(parents=True)
    checks = {name: {"status": "pending"} for name in
              ("k_cases", "G04_log", "capture_mode_parity", "reducer_contract", "generated_histories",
               "reducer_undo", "removed_first_image_check", "earlier_build_rerun")}
    result = {"step": "S005", "host": "postgres", "scope": "correctness-only", "sha": head,
              "versions": {"postgresql": found}, "checks": checks, "not_measured": not_measured("S005"),
              "zfs_due": [*ZFS_DUE, *(f"card condition: {name}" for name in conditions("S005"))],
              "future_cases": {case: {"status": "pending", "due_step": when} for case, when in FUTURE.items()},
              "future_checks": LATER}
    try:
        with tempfile.TemporaryDirectory(prefix="tyn-s005-") as temporary:
            directory = Path(temporary)
            work = folder / "work"
            work.mkdir()
            target = directory / "target"
            binary = build(ROOT, target)
            for name, extra in (("_log", "-c wal_level=logical"), ("_ledger", ""), ("_keys", "")):
                (work / name[1:]).mkdir()
                try:
                    done = run_server_command(
                        [sys.executable, "-B", "ci/with_postgres.py", sys.executable, "-B", "ci/accept_s005.py", name,
                         str(work / name[1:]), str(binary)], ROOT,
                        {**os.environ, "TYN_PG_BIN": str(options.pg_bin), "PG_BIN": str(options.pg_bin),
                         "TYN_PG_OPTIONS": extra}, 900)
                    (folder / f"{name[1:]}.log").write_text(done.stdout + done.stderr)
                except (OSError, subprocess.SubprocessError) as error:
                    # The other server still runs, so a mismatch already found is still read below.
                    result["reason"] = f"incomplete run ({type(error).__name__})"
            log, ledger = read(work / "log/log.json"), read(work / "ledger/ledger.json")
            keys = read(work / "keys/keys.json")
            initial = initial_rows(fixture("S002")["fixture"])
            result["cases"] = [log.get("cases", {}).get(label, {"case": label, "status": "pending"})
                               for label in LABELS]
            checks["k_cases"]["status"] = combined(case["status"] for case in result["cases"][:-1])
            checks["G04_log"]["status"] = combined([result["cases"][-1]["status"]])
            per_case = {}
            for label in LABELS:
                capture = read(work / f"log/{label}.capture.json")
                per_case[label] = both(
                    parity(capture, ledger.get(label, {}),
                           ledger_reducer(binary, work / "ledger", label, log.get("oid"))),
                    key_parity(capture, log.get("oid"), initial, keys.get(label, {})))
            checks["capture_mode_parity"] = {"status": combined(case["status"] for case in per_case.values()),
                                             "key_ledger_reads": KEY_READS, "cases": per_case}
            undone = log.get("undo", {})
            checks["reducer_undo"] = {"status": combined(undone.get(label, {}).get("status", "pending")
                                                         for label in UNDO), "trials": undone}
            proofs = conditions("S005")
            version = pins["rust"]["version"]
            run_conformance(directory, target, version, "S005", proofs)
            for name in ("reducer_contract", "generated_histories"):
                checks[name] = proofs[name]
            if log.get("cases", {}).get("K02", {}).get("reducer") == "match":
                checks["removed_first_image_check"] = mutant_check(directory, work / "log", head, log["oid"])
            if options.previous:
                (folder / "previous").mkdir()
                rerun = previous_build(folder / "previous", options.pg_bin,
                                       previous={"revision": options.previous, "step": "S004"})
                checks["earlier_build_rerun"] = {**rerun, "status": rerun["status"].replace("unfinished", "pending")}
        result["expected_sha256"] = {step: sha(ROOT / "tests/cases" / step / "expected.json")
                                     for step in ("S002", "S004", "S005")}
        if clean_head() != head:
            raise ValueError("the revision changed during the run")
    except (OSError, RuntimeError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as error:
        result["reason"] = f"incomplete run ({type(error).__name__})"
    postgres = combined(check["status"] for check in checks.values())
    if "reason" in result and postgres == "match":
        postgres = "pending"
    wrong = postgres == "mismatch"
    # Correctness stays pending: the card asks these of a ZFS host.
    result.update(status="mismatch" if wrong else "inconclusive", timing="not measured",
                  correctness="mismatch" if wrong else "pending", postgres_checks=postgres)
    write(folder / "cases.json", result)
    seal(folder)
    print(json.dumps({name: result[name] for name in ("status", "correctness", "timing", "postgres_checks", "host")}
                     | {"results": str(folder)}))
    return EXIT[result["status"]]


def main(args):
    if args[:1] == ["_log"]:
        log_server(Path(args[1]), args[2])
        return 0
    if args[:1] == ["_keys"]:
        key_server(Path(args[1]))
        return 0
    if args[:1] == ["_ledger"]:
        ledger_server(Path(args[1]))
        return 0
    parser = argparse.ArgumentParser(prog="ci/run accept", allow_abbrev=False)
    parser.add_argument("step", choices=["S005"])
    parser.add_argument("--postgres", action="store_true", required=True)
    parser.add_argument("--pg-bin", type=lambda path: Path(path).resolve(), default=Path("/usr/lib/postgresql/18/bin"))
    parser.add_argument("--previous", help="the accepted earlier build, whose K01 and K02 are rerun")
    return postgres_run(parser.parse_args(args))


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
