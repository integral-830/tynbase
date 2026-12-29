"""Judge the S004 ledger controls, the capture-off undo and the rows of the after-undo reruns.

    python3 tools/oracle/judge_s004_drills.py sql {catalog,settings,rows}   the queries to save
    python3 tools/oracle/judge_s004_drills.py controls DIR
    python3 tools/oracle/judge_s004_drills.py capture-off DIR
    python3 tools/oracle/judge_s004_drills.py after-undo-rows DIR PREVIOUS_SHA

The queries are the judge's own, so the catalog and row facts are not the product's report.
A missing or unreadable input is "pending", never "match". Inputs: s004-judge-interface.md.
"""
import json
import pathlib
import sys

EXIT = {"match": 0, "mismatch": 1, "usage": 2, "pending": 4}
KINDS = ("key", "append", "summary")
ROOT = pathlib.Path(__file__).resolve().parents[2]
SQL = {
    # psql -v schema=NAME: the schema that holds the ledger and its functions.
    "catalog": """SELECT json_build_object(
 'wal_level', current_setting('wal_level'),
 'relations', (SELECT json_agg(json_build_object('name', n.nspname || '.' || c.relname, 'triggers',
     coalesce((SELECT json_agg(json_build_object('type', t.tgtype::int, 'enabled', t.tgenabled,
         'old', t.tgoldtable, 'new', t.tgnewtable, 'schema', f.pronamespace::regnamespace::text,
         'version', 'trigger:' || t.oid, 'xmin', t.xmin::text))
       FROM pg_trigger t JOIN pg_proc f ON f.oid = t.tgfoid
       WHERE t.tgrelid = c.oid AND NOT t.tgisinternal), '[]'::json)))
   FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
   WHERE c.relkind IN ('r', 'p') AND c.relpersistence = 'p' AND n.nspname NOT LIKE 'pg\\_%'
     AND n.nspname NOT IN ('information_schema', 'tyn_scratch', :'schema')),
 'functions', (SELECT json_agg(json_build_object('definer', p.prosecdef, 'config', p.proconfig,
     'agent_owns', pg_has_role('tyn_agent', p.proowner, 'MEMBER'),
     'agent_executes', has_function_privilege('tyn_agent', p.oid, 'EXECUTE'),
     'version', 'function:' || p.oid, 'xmin', p.xmin::text))
   FROM pg_proc p WHERE p.pronamespace = (:'schema')::regnamespace),
 'tables', (SELECT json_agg(json_build_object(
     'agent_owns', pg_has_role('tyn_agent', k.relowner, 'MEMBER'),
     'agent_reaches', CASE WHEN k.relkind = 'S' THEN has_sequence_privilege('tyn_agent', k.oid, 'USAGE, SELECT, UPDATE')
       ELSE has_table_privilege('tyn_agent', k.oid, 'SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER')
         OR has_any_column_privilege('tyn_agent', k.oid, 'SELECT, INSERT, UPDATE, REFERENCES') END,
     'version', 'table:' || k.oid, 'xmin', k.xmin::text))
   FROM pg_class k WHERE k.relnamespace = (:'schema')::regnamespace AND k.relkind IN ('r', 'p', 'S')),
 'agent_uses_schema', has_schema_privilege('tyn_agent', :'schema', 'USAGE'));""",
    "settings": """SELECT json_build_object('wal_level', current_setting('wal_level'),
 'slots', (SELECT count(*) FROM pg_replication_slots), 'publications', (SELECT count(*) FROM pg_publication));""",
    "rows": """SELECT json_agg(json_build_array(id::text, status::text) ORDER BY id)
 FROM public.orders WHERE id IN (7, 8, 9, 10);""",
}
# What K02 leaves in each control: an old-key and a new-key entry per update, kept until seal
# (DATA_STRUCTURES, key ledger: "One row per old key and per new key"); one entry per update;
# first and last image per key.
K02 = {"key": [["7"]] * 2 + [["8"]] * 4,
       "append": [["7", "0", "1"], ["8", "0", "1"], ["8", "1", "0"]],
       "summary": [["7", "0", "1"], ["8", "0", "0"]]}


def load(path):
    return json.loads(path.read_bytes())


def covered(relation, schema):
    """Separate AFTER statement triggers for each event, ENABLE ALWAYS, with transition tables."""
    events = {}
    for trigger in relation["triggers"]:
        if trigger["schema"] == schema and trigger["enabled"] == "A" and not trigger["type"] & 3:
            events[trigger["type"]] = (trigger["old"] is not None, trigger["new"] is not None)
    # 4 insert, 8 delete, 16 update, 32 truncate; bit 1 is per row and bit 2 is BEFORE.
    return events.get(4) == (False, True) and events.get(8) == (True, False) \
        and events.get(16) == (True, True) and 32 in events


def controls(folder):
    checks = {}
    for kind in KINDS:
        def catalog(kind=kind):
            return load(folder / kind / "catalog.json")

        def ledger(kind=kind):
            found = load(folder / kind / "ledger.json")
            if found["format"] != "tyn-s004-controls/1":
                raise ValueError("format")
            return found

        def seed(kind=kind):
            record, manifest = load(folder / kind / "seed-record.json"), load(folder / kind / "manifest.json")
            # A record of another seed, or none, says nothing about this one.
            if record["format"] != "tyn-s004-seed-record/1" or record["manifest_digest"] != manifest["manifest_digest"]:
                raise ValueError("the record is not of this seed")
            return record

        checks.update({
            f"{kind}.replica_wal": lambda c=catalog: c()["wal_level"] == "replica",
            f"{kind}.every_relation_covered": lambda c=catalog, l=ledger: bool(c()["relations"]) and all(
                covered(relation, l()["schema"]) for relation in c()["relations"]),
            f"{kind}.functions_protected": lambda c=catalog: bool(c()["functions"]) and all(
                f["definer"] and "search_path=pg_catalog, pg_temp" in (f["config"] or [])
                and not f["agent_owns"] and not f["agent_executes"] for f in c()["functions"]),
            f"{kind}.agent_has_no_schema_usage": lambda c=catalog: c()["agent_uses_schema"] is False,
            f"{kind}.ledger_tables_protected": lambda c=catalog: bool(c()["tables"]) and not any(
                t["agent_owns"] or t["agent_reaches"] for t in c()["tables"]),
            # Capture triggers only: an application's own trigger is no part of the control.
            f"{kind}.catalog_versions_recorded": lambda c=catalog, s=seed, l=ledger:
                bool(c()["functions"] and c()["tables"])
                and all(s()["catalog_versions"].get(item["version"]) == item["xmin"] for item in
                        c()["functions"] + c()["tables"]
                        + [t for r in c()["relations"] for t in r["triggers"] if t["schema"] == l()["schema"]]),
            f"{kind}.k02_entries": lambda l=ledger, k=kind: sorted(l()["after_k02"]) == K02[k],
            f"{kind}.rollback_leaves_nothing": lambda l=ledger: l()["entries_after_rollback"] == 0,
        })
    return checks


def final_rows(case):
    rows = {7: "0", 8: "0", 9: None}
    record = load(ROOT / "fixtures/kcases" / f"{case.lower()}.json")
    for key, (_, after) in record["runs"][0]["changes"].items():
        if after == "absent":
            rows.pop(int(key), None)
        else:
            rows[int(key)] = None if after == "null" else after.removeprefix("int4:")
    return [[str(key), rows[key]] for key in sorted(rows)]


def capture_off(folder):
    undo = lambda: load(folder / "undo.json")
    return {
        "capture_is_off": lambda: load(folder / "settings.json") == {"wal_level": "replica", "slots": 0,
                                                                     "publications": 0},
        "k01_committed": lambda: load(folder / "rows.json") == final_rows("K01"),
        "dataset_gone": lambda: undo()["dataset_present"] is False,
        "postmaster_gone": lambda: undo()["postmaster_alive"] is False,
        "socket_gone": lambda: undo()["socket_entries"] == [],
    }


def after_undo_rows(folder, previous):
    """Rows only. The budget reruns after an undo are a separate check."""
    checks = {"previous_build": lambda: load(folder / "build.json")["sha"].startswith(previous)}
    for case in ("K01", "K02"):  # K15 states no rows and is first due at S007
        checks[case] = lambda case=case: load(folder / f"{case.lower()}-rows.json") == final_rows(case)
    return checks


def judge(name, checks):
    result = {}
    for check, step in checks.items():
        try:
            result[check] = "match" if step() else "mismatch"
        except (OSError, ValueError, KeyError, TypeError, IndexError, AttributeError):
            result[check] = "pending"
    status = next((s for s in ("mismatch", "pending") if s in result.values()), "match")
    return {"tool": "tyn-oracle/1", "judge": name, "status": status, "checks": result}


def main(argv):
    if len(argv) == 2 and argv[0] == "sql" and argv[1] in SQL:
        print(SQL[argv[1]])
        return EXIT["match"]
    wanted = {"controls": (controls, 2), "capture-off": (capture_off, 2), "after-undo-rows": (after_undo_rows, 3)}
    make, length = wanted.get(argv[0] if argv else "", (None, 0))
    if len(argv) != length or not pathlib.Path(argv[1]).is_dir() or length == 3 and len(argv[2]) < 7:
        print("usage: judge_s004_drills.py sql NAME | controls DIR | capture-off DIR | after-undo-rows DIR SHA",
              file=sys.stderr)
        return EXIT["usage"]
    result = judge(argv[0], make(pathlib.Path(argv[1]), *argv[2:]))
    if argv[0] == "after-undo-rows":
        result["not_due"] = {"K15": "not due before S007"}
    print(json.dumps(result))
    return EXIT[result["status"]]


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
