#!/usr/bin/env python3
"""Read the saved reports of one revision and say which correctness checks they close. Read only.

    python3 tools/oracle/correctness.py --sha SHA [--s002 DIR] [--s003 DIR] [--s003-bench DIR]
        [--s004 DIR] [--s005 DIR] [--s005-postgres DIR] [--s006 DIR]

DIR is the folder a run saved: bench/results/S002/<id> (run.json), tests/results/S00N/<id>
(cases.json), for --s003-bench bench/results/S003/<id> (its host facts), and for --s006 the drive
folder with oracle.json. tests/cases/correctness.json names which report may close each check.
A folder that was not given, is of another revision, is not sealed or lacks a field leaves its
checks pending. "not due" and "not run" hold nothing open and are never a match. Exit 0 match, 1 mismatch,
2 usage, 4 pending.
"""
import argparse
import hashlib
import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[2]
TABLE = ROOT / "tests/cases/correctness.json"
EXIT = {"match": 0, "mismatch": 1, "usage": 2, "pending": 4}
REPORTS = {"s002": "run.json", "s003": "cases.json", "s003-bench": "host-facts.txt", "s004": "cases.json",
           "s005": "cases.json", "s005-postgres": "cases.json", "s006": "oracle.json"}
# What tells the wanted report from another run of the same step.
NOT_RUN = (("S006", "G09"), ("S006", "R6"))  # no other check can be declared not run
KINDS = {"s002": lambda r: r["benchmark"] == "BM-12.b", "s003": lambda r: "branch_verdicts_pending" in r,
         "s004": lambda r: r["step"] == "S004" and "conditions" in r and r["host"] != "postgres",
         "s005": lambda r: r["step"] == "S005" and "conditions" in r and r["host"] != "postgres",
         "s005-postgres": lambda r: r["step"] == "S005" and r["host"] == "postgres",
         "s006": lambda r: r["format"] == "tyn-s006-oracle/1"}


def sha(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def intact(folder, manifest, report):
    """Every listed file is there with its digest, and the report is one of them or lists them."""
    folder = folder.resolve()
    if not manifest:
        return False
    for name, digest in manifest.items():
        path = (folder / name).resolve()
        if folder not in path.parents or not path.is_file() or sha(path) != digest:
            return False
    return report is None or report in manifest


def read(source, folder, revision):
    """(report, facts digest, reason it cannot close a check). The report is None when unusable even to refute."""
    path = folder / REPORTS[source]
    try:
        if source == "s006":
            report = json.loads(path.read_bytes())
            sealed = intact(folder, report["artifacts"], None)
        else:
            sums = dict(line.split("  ", 1)[::-1] for line in (folder / "SHA256SUMS").read_text().splitlines())
            sealed = intact(folder, sums, REPORTS[source])
            if source == "s003-bench":
                return None, sha(path), None if sealed else "the folder does not agree with its SHA256SUMS"
            report = json.loads(path.read_bytes())
        if not KINDS[source](report):
            return None, None, "not the report of this run"
        if report["sha"] != revision:
            return None, None, "another revision"
        facts = sha(folder / "host-facts.txt") if source == "s002" else report.get("host_facts_sha256")
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as error:
        return None, None, f"cannot be read ({type(error).__name__})"
    return report, facts, None if sealed else "the folder does not agree with its digests"


def field(report, dotted):
    """Names such as BM-01.c hold a dot, so the longest key that fits is taken."""
    if not dotted:
        return report
    parts = dotted.split(".")
    for end in range(len(parts), 0, -1):
        name = ".".join(parts[:end])
        if name in report:
            return field(report[name], ".".join(parts[end:]))
    raise KeyError(dotted)


def apply(report, rule, *given):
    """match, mismatch or pending, by one rule of the table."""
    try:
        if rule == "k_verdicts":
            wanted = json.loads((ROOT / "tests/cases/S006/expected.json").read_text())["required_k_cases"]
            seen = report["methods"][given[0]]["k_verdicts"]
            states = []
            for case in wanted:
                record = json.loads((ROOT / "fixtures/kcases" / f"{case.lower()}.json").read_text())
                got = seen.get(case, "pending")
                states.append("match" if got == record["runs"][0]["verdict"] else
                              "mismatch" if got in ("PASS", "FAIL", "UNKNOWN") else "pending")
            return next((state for state in ("mismatch", "pending") if state in states), "match")
        if rule == "case":
            found = [entry["status"] for entry in report["cases"] if entry["case"] == given[0]]
            value = found[0] if len(found) == 1 else None
        else:
            value = field(report, given[0])
        if rule in ("value", "case", "recorded"):
            good = "recorded" if rule == "recorded" else "match"
            return "match" if value == good else "mismatch" if value == "mismatch" else "pending"
        if rule == "equals":
            held = type(value) is type(given[1]) and value == given[1]
        elif rule == "absent":
            held = isinstance(value, list) and given[1] not in value
        elif rule == "present":
            held = bool(value)
        elif rule == "only_not_due":
            held = isinstance(value, list) and set(value) <= set(report["branch_verdicts_not_due"])
        else:
            raise ValueError(f"unknown rule {rule}")
        return "match" if held else "pending"
    except (KeyError, TypeError, AttributeError, IndexError):
        return "pending"


def judge(folders, revision, table):
    reports = {source: read(source, folder, revision) for source, folder in folders.items()}
    facts = {source: digest for source, (_, digest, reason) in reports.items()
             if reason is None and source in (*table["zfs_sources"], "s003-bench")}
    # S003 saves its host facts beside its timing, not with its cases.
    facts.pop("s003", None)
    one_host = len(set(facts.values())) == 1 and None not in facts.values()

    def refusal(source):
        if source not in reports:
            return "not given"
        reason = reports[source][2]
        if reason or source not in table["zfs_sources"]:
            return reason
        if source == "s003" and "s003-bench" not in facts:
            return "no sealed --s003-bench folder for its host facts"
        return None if one_host else "the host facts digests differ"

    steps = {}
    for step, rows in table["steps"].items():
        checks = []
        for row in rows:
            if row.get("timing"):
                checks.append({"check": row["check"], "status": "not measured"})
                continue
            states, by, why = [], None, []
            for closing, rules in ((True, row["closes"]), (False, row.get("refutes", []))):
                for source, *rule in rules:
                    report = reports.get(source, (None,))[0]
                    state = "pending" if report is None else apply(report, *rule)
                    reason = refusal(source)
                    if state == "match" and (not closing or reason):
                        state = "pending"
                    if closing and reason:
                        why.append(f"{source}: {reason}")
                    if state != "pending" and (by is None or state == "mismatch"):
                        by = str(folders[source] / REPORTS[source])
                    states.append(state)
            status = "mismatch" if "mismatch" in states else "match" if "match" in states else "pending"
            if "not_due" in row and status != "mismatch":
                status = "not due"  # it holds nothing open and is never a match
            if "not_run" in row:
                if (step, row["check"]) not in NOT_RUN:
                    raise ValueError(f"{step} {row['check']} cannot be declared not run")
                # A report that judged evidence of it (match, pending, mismatch) is taken as it says.
                report = reports.get("s006", (None,))[0] or {}
                if report.get("checks", {}).get(row["check"]) in (None, "not run"):
                    status = "not run"
            found = {"check": row["check"], "status": status}
            if status in ("match", "mismatch"):
                found["receipt"] = by
            elif status in ("not due", "not run"):
                found["why"] = row[status.replace(" ", "_")]
            elif why:
                found["why"] = "; ".join(why)
            checks.append(found)
        states = [found["status"] for found in checks]
        steps[step] = {"status": next((s for s in ("mismatch", "pending") if s in states), "match"), "checks": checks}
    states = [step["status"] for step in steps.values()]
    status = next((s for s in ("mismatch", "pending") if s in states), "match")
    not_run = [found["check"] for step in steps.values() for found in step["checks"] if found["status"] == "not run"]
    # The drive's notes, as it wrote them. They change no check.
    notes = (reports.get("s006", (None,))[0] or {}).get("notes") or []
    return {"tool": "tyn-oracle/1", "judge": "correctness", "sha": revision, "status": status, "not_run": not_run,
            "steps": steps, "notes": notes}


def main(argv):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--sha", required=True)
    for source in REPORTS:
        parser.add_argument(f"--{source}", type=pathlib.Path, dest=source)
    options = vars(parser.parse_args(argv))
    folders = {source: options[source] for source in REPORTS if options[source] is not None}
    result = judge(folders, options["sha"], json.loads(TABLE.read_text()))
    for step, found in result["steps"].items():
        print(f"{step}: {found['status']}")
        for check in found["checks"]:
            note = check.get("receipt") or check.get("why") or ""
            print(f"  {check['status']:<12} {check['check']}" + (f"  [{note}]" if note else ""))
    for note in result["notes"]:
        print(f"S006 note: {note}")
    print(json.dumps({key: result[key] for key in ("tool", "judge", "sha", "status", "not_run")}))
    return EXIT[result["status"]]


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
