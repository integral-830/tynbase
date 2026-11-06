"""Check the case files against docs/testing.md, format tyn-case/1. No database is needed.

python fixtures/kcases/validate.py             checks the 20 records and their scripts
python fixtures/kcases/validate.py self-test   damages copies in memory and expects each to be found
"""

import json
import re
import sys
from pathlib import Path

CASES = [f"K{n:02}" for n in range(1, 21)]
TOP = {"format", "case", "title", "goal", "runs"}
RUN = {"id", "script", "allowed", "fault", "script_writes", "changes", "committed_keys", "verdict", "reason"}
RUN_IDS = {"K16": ["open-writer", "prepared"], "K17": ["partial", "foreign"]}
START = {"7": "int4:0", "8": "int4:0", "9": "null", "10": "absent"}
GOAL = {"7": ["int4:0", "int4:1"]}

# Reason of an UNKNOWN run: the fault that causes it, and whether `changes` is stated.
UNKNOWN = {
    "writer_active": ("writer_active", False),
    "prepared_transaction": ("prepared_transaction", False),
    "extra_writer": ("extra_writer", True),
    "wal_unavailable": ("evidence_gap", False),
    "export_foreign": ("export_foreign", False),
    "export_incomplete": ("export_incomplete", False),
}
FAULT_FIELDS = {
    "client_timeout_before_write": {"timeout_ms"},
    "client_timeout_after_commit": {"timeout_ms"},
    "writer_active": set(),
    "prepared_transaction": set(),
    "extra_writer": {"second_script"},
    "evidence_gap": {"drop"},
    "export_foreign": set(),
    "export_incomplete": {"drop_rows"},
    "regrade": {"of", "kept"},
}


def no_duplicates(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("a field appears twice")
    return result


def is_value(value):
    if value in ("absent", "null"):
        return True
    match = re.fullmatch(r"int4:(0|-?[1-9][0-9]*)", value)
    return bool(match) and -(2**31) <= int(match[1]) < 2**31


def check_keys(keys, name):
    for key in keys:
        if not re.fullmatch(r"0|-?[1-9][0-9]*", key):
            yield "key", f"{name} holds {key!r}"
            return
    if [int(k) for k in keys] != sorted({int(k) for k in keys}):
        yield "key_order", f"{name} is not sorted by number or repeats a key"


def check_changes(changes, name):
    yield from check_keys(changes, name)
    for key, (before, after) in changes.items():
        if not is_value(before) or not is_value(after):
            yield "value", f"{name} of {key} is not encoded as the format says"
        elif before == after or START.get(key, before) != before:
            yield "value", f"{name} of {key} is no change from the test table"


def statements(script):
    lines = (line.split("--")[0].strip() for line in script.splitlines())
    return [line for line in lines if line]


def check_run(case, run, records, files):
    if set(run) != RUN:
        yield "fields", "a run has missing or unknown fields"
        return
    changes, committed, writes = run["changes"], run["committed_keys"], run["script_writes"]
    verdict, reason, fault = run["verdict"], run["reason"], run["fault"]
    for name in ("allowed", "script_writes", "committed_keys"):
        if not isinstance(run[name], list) and not (name == "committed_keys" and run[name] is None):
            yield "fields", f"{name} is not a list"
            return
        yield from check_keys(run[name] or [], name)
    if changes is not None:
        yield from check_changes(changes, "changes")

    kind = None
    if fault is not None:
        kind = fault["kind"]
        if kind not in FAULT_FIELDS or set(fault) != FAULT_FIELDS[kind] | {"kind"}:
            yield "fault", f"fault {kind!r} is unknown or has wrong fields"
            return
        for field in FAULT_FIELDS[kind] & {"timeout_ms", "drop", "drop_rows"}:
            if type(fault[field]) is not int or fault[field] < 1:
                yield "fault", f"{field} is not a positive integer"

    for name in [run["script"]] + ([fault["second_script"]] if kind == "extra_writer" else []):
        if "/" in name or name not in files:
            yield "missing_file", f"{name} is not in the folder"
        elif "\\" in files[name]:
            yield "script", f"{name} holds a backslash command"

    if verdict == "UNKNOWN":
        if reason not in UNKNOWN or kind != UNKNOWN[reason][0]:
            yield "reason", f"UNKNOWN with reason {reason!r} does not fit fault {kind!r}"
            return
        if committed is not None or (changes is not None) != UNKNOWN[reason][1]:
            yield "null_rule", f"{reason} states a fact it may not state, or leaves one out"
    else:
        if kind in {cause for cause, _ in UNKNOWN.values()}:
            yield "reason", f"fault {kind!r} must give UNKNOWN"
        if changes is None or committed is None:
            yield "null_rule", f"{verdict} needs changes and committed_keys"
            return
        if not set(committed) <= set(run["allowed"]):
            expected = ("FAIL", "key_not_allowed")
        elif changes != GOAL:
            expected = ("FAIL", "goal_not_met")
        else:
            expected = ("PASS", None)
        if (verdict, reason) != expected:
            yield "reason", f"the facts give {expected}, the record says {(verdict, reason)}"
        if committed != writes:
            yield "script_writes", "script_writes and committed_keys differ although the evidence is complete"
    if changes is not None and not set(changes) <= set(writes):
        yield "script_writes", "a changed key is missing from script_writes"

    if (kind == "regrade") != (case == "K18"):
        yield "regrade", "only K18 grades again"
    elif kind == "regrade":
        first = records["K02"]["runs"][0]
        if fault["of"] != "K02" or fault["kept"] != {"verdict": first["verdict"], "reason": first["reason"]}:
            yield "regrade", "the kept grade is not the grade of K02"
        if any(run[name] != first[name] for name in ("script_writes", "changes", "committed_keys")):
            yield "regrade", "the facts differ from K02"
        if statements(files.get(run["script"], "")) != statements(files.get(first["script"], "")):
            yield "k18_script", "the statements differ from K02"


def check_record(case, records, files):
    record = records[case]
    if set(record) != TOP:
        yield "fields", "the record has missing or unknown fields"
        return
    if record["format"] != "tyn-case/1" or record["case"] != case or not isinstance(record["title"], str):
        yield "fields", "format, case or title is wrong"
    yield from check_changes(record["goal"], "goal")
    if record["goal"] != GOAL:
        yield "goal", "the goal is order 7 from 0 to 1 in every case"
    if [run.get("id") for run in record["runs"]] != RUN_IDS.get(case, ["main"]):
        yield "run_ids", f"the runs must be {RUN_IDS.get(case, ['main'])}"
    for run in record["runs"]:
        yield from check_run(case, run, records, files)


def check(files):
    """Return a list of (case, code, detail). `files` maps a relative name to its text."""
    problems, records = [], {}
    for case in CASES:
        name = case.lower()
        if f"{name}.sql" not in files:
            problems.append((case, "missing_file", f"{name}.sql is missing"))
        if f"{name}.json" not in files:
            problems.append((case, "missing_case", f"{name}.json is missing"))
            continue
        try:
            records[case] = json.loads(files[f"{name}.json"], object_pairs_hook=no_duplicates)
        except ValueError as error:
            problems.append((case, "json", str(error)))
    for name in files:
        if name.endswith(".json") and name[:-5].upper() not in CASES:
            problems.append((name, "extra_case", "no case has this name"))
    if "broken/k02.sql" not in files:
        problems.append(("K02", "missing_file", "broken/k02.sql is missing"))
    for case in records:
        try:
            for code, detail in check_record(case, records, files):
                problems.append((case, code, detail))
        except (AttributeError, IndexError, KeyError, TypeError, ValueError) as error:
            problems.append((case, "fields", f"a field has the wrong shape: {error!r}"))
    return problems


def self_test(files):
    """Damage one thing at a time. Return the damages that were not found."""

    def edit(name, old, new):
        assert old in files[name], (name, old)
        return {**files, name: files[name].replace(old, new, 1)}

    def without(name):
        return {key: text for key, text in files.items() if key != name}

    damages = [
        ("missing_case", without("k05.json")),
        ("missing_file", without("k05.sql")),
        ("missing_file", without("k20-second.sql")),
        ("missing_file", without("broken/k02.sql")),
        ("json", edit("k01.json", "{", "")),
        ("json", edit("k01.json", '"title"', '"case"')),
        ("fields", edit("k01.json", '"allowed"', '"permitted"')),
        ("fields", edit("k01.json", '"script_writes": ["7"]', '"script_writes": 7')),
        ("key", edit("k01.json", '"allowed": ["7"]', '"allowed": ["07"]')),
        ("key_order", edit("k05.json", '["7", "10"]', '["10", "7"]')),
        ("value", edit("k12.json", '"absent", "int4:0"', '"absent", "0"')),
        ("value", edit("k12.json", '"absent", "int4:0"', '"absent", "int4:0+pad"')),
        ("value", edit("k10.json", '"null", "absent"', '"int4:0", "absent"')),
        ("goal", edit("k19.json", '"int4:1"', '"int4:2"')),
        ("reason", edit("k02.json", '"key_not_allowed"', '"goal_not_met"')),
        ("reason", edit("k02.json", '"FAIL"', '"PASS"')),
        ("reason", edit("k15.json", '"wal_unavailable"', '"extra_writer"')),
        ("null_rule", edit("k15.json", '"committed_keys": null', '"committed_keys": ["7"]')),
        ("null_rule", edit("k16.json", '"changes": null', '"changes": {"7": ["int4:0", "int4:1"]}')),
        ("null_rule", edit("k01.json", '"committed_keys": ["7"]', '"committed_keys": null')),
        ("fault", edit("k17.json", '"drop_rows": 1', '"drop_rows": 0')),
        ("run_ids", edit("k17.json", '"partial"', '"main"')),
        ("script_writes", edit("k06.json", '"script_writes": ["7"]', '"script_writes": ["7", "8"]')),
        ("script", edit("k01.sql", "UPDATE", "\\echo\nUPDATE")),
        ("regrade", edit("k18.json", '"verdict": "FAIL"', '"verdict": "PASS"')),
        ("k18_script", edit("k18.sql", "status = 0", "status = 1")),
    ]
    missed = [f"{code} (damage {n})" for n, (code, damaged) in enumerate(damages, 1)
              if code not in {found for _, found, _ in check(damaged)}]
    return len(damages), missed


def finish(code, status, **fields):
    print(json.dumps({"tool": "tyn-kcases/1", "status": status, **fields}))
    return code


def main(args):
    if args not in ([], ["self-test"]):
        print(__doc__)
        return finish(2, "usage")
    folder = Path(__file__).resolve().parent
    files = {path.relative_to(folder).as_posix(): path.read_text(encoding="utf-8")
             for path in folder.rglob("*") if path.suffix in (".json", ".sql")}
    problems = check(files)
    for case, code, detail in problems:
        print(f"{case}: {code}: {detail}")
    if problems:
        return finish(1, "mismatch", detected=sorted({code for _, code, _ in problems}))
    if not args:
        return finish(0, "match", cases=len(CASES))
    count, missed = self_test(files)
    for item in missed:
        print(f"not found: {item}")
    if missed:
        return finish(1, "mismatch", detected=["missed_damage"])
    return finish(0, "match", damages=count)


if __name__ == "__main__":
    try:
        code = main(sys.argv[1:])
    except Exception as error:
        print(f"unexpected error: {error!r}", file=sys.stderr)
        code = finish(4, "unfinished")
    sys.exit(code)
