"""The correctness summary on fabricated report folders. No server."""
import hashlib
import json
import pathlib
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).parent))
import correctness as c  # noqa: E402

SHA = "a" * 40
TABLE = json.loads(c.TABLE.read_text())
FACTS = "one host\n"
DIGEST = hashlib.sha256(FACTS.encode()).hexdigest()


def put(report, dotted, value):
    """Set a field the way the runners nest it; BM-01.c is one key."""
    for dot_key in ("BM-01.c", "BM-02.c"):
        dotted = dotted.replace(dot_key, dot_key.replace(".", "~"))
    *path, last = [part.replace("~", ".") for part in dotted.split(".")]
    for part in path:
        report = report.setdefault(part, {})
    report[last] = value


def reports():
    """Every field the table asks for, holding what closes it."""
    found = {"s002": {"benchmark": "BM-12.b"}, "s003": {"branch_verdicts_not_due": {"K15": "S007"}},
             "s004": {"step": "S004", "host": "h", "cases": []}, "s005": {"step": "S005", "host": "h", "cases": []},
             "s005-postgres": {"step": "S005", "host": "postgres"}, "s006": {"format": "tyn-s006-oracle/1"}}
    for rows in TABLE["steps"].values():
        for row in rows:
            for source, rule, *given in row.get("closes", []):
                report = found[source]
                if rule == "case":
                    report["cases"].append({"case": given[0], "status": "match"})
                elif rule in ("value", "recorded"):
                    put(report, given[0], "match" if rule == "value" else "recorded")
                elif rule == "equals":
                    put(report, given[0], given[1])
                elif rule == "absent":
                    put(report, given[0], [])
                elif rule == "present":
                    put(report, given[0], {"a": 1})
                elif rule == "only_not_due":
                    put(report, given[0], ["K15"])
    verdicts = {f"K{n:02}": json.loads((c.ROOT / f"fixtures/kcases/k{n:02}.json").read_text())["runs"][0]["verdict"]
                for n in (*range(1, 15), 19)}
    for method in ("log", "key", "append", "summary"):
        put(found["s006"], f"methods.{method}.k_verdicts", dict(verdicts))
    for name, report in found.items():
        report["sha"] = SHA
        if name not in ("s002", "s003", "s005-postgres"):
            report["host_facts_sha256"] = DIGEST
    return found


class Correctness(unittest.TestCase):
    def run_judge(self, change=None, tamper=None, drop=()):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = pathlib.Path(temp.name)
        found = reports()
        if change:
            change(found)
        folders = {}
        for source, name in c.REPORTS.items():
            if source in drop:
                continue
            folder = folders[source] = root / source
            folder.mkdir()
            if source in ("s002", "s003-bench"):
                (folder / "host-facts.txt").write_text(FACTS)
            if source == "s006":
                (folder / "evidence").write_text("e")
                found[source]["artifacts"] = {"evidence": hashlib.sha256(b"e").hexdigest()}
            if source != "s003-bench":
                (folder / name).write_text(json.dumps(found[source]))
            if source != "s006":
                (folder / "SHA256SUMS").write_text("".join(
                    f"{c.sha(path)}  {path.name}\n" for path in folder.iterdir() if path.name != "SHA256SUMS"))
        if tamper:
            (root / tamper).write_text("changed")
        result = c.judge(folders, SHA, TABLE)
        states = {(step, check["check"]): check["status"] for step, value in result["steps"].items()
                  for check in value["checks"]}
        return result, states

    def test_complete_evidence_closes_every_due_check(self):
        result, states = self.run_judge()
        self.assertNotIn("pending", states.values())
        self.assertEqual([key for key, state in states.items() if state == "not due"],
                         [("S005", "branch_policy_verdicts")])
        self.assertEqual({step: value["status"] for step, value in result["steps"].items()},
                         dict.fromkeys(("S002", "S003", "S004", "S005", "S006"), "match"))

    def test_nothing_given_is_nothing_matched(self):
        states = c.judge({}, SHA, TABLE)
        self.assertEqual(states["status"], "pending")
        self.assertNotIn("match", {check["status"] for step in states["steps"].values() for check in step["checks"]})

    def test_a_mismatch_anywhere_wins(self):
        def refuted(found):  # the ZFS report says match, the --postgres report does not
            found["s005-postgres"]["checks"]["G04_log"] = {"status": "mismatch"}
        self.assertEqual(self.run_judge(refuted)[1]["S005", "G04_log"], "mismatch")

        def wrong_verdict(found):
            found["s006"]["methods"]["log"]["k_verdicts"]["K01"] = "FAIL"
        states = self.run_judge(wrong_verdict)[1]
        self.assertEqual((states["S005", "BM-01.c"], states["S006", "K verdicts of the log method"]),
                         ("mismatch", "mismatch"))

    def test_not_due_is_never_a_match_but_a_mismatch_counts(self):
        key = ("S005", "branch_policy_verdicts")
        for status, wanted in (("match", "not due"), ("pending", "not due"), ("mismatch", "mismatch")):
            def condition(found):
                put(found["s005"], "conditions.branch_policy_verdicts.status", status)
            self.assertEqual(self.run_judge(condition)[1][key], wanted, status)
        self.assertEqual(c.judge({}, SHA, TABLE)["steps"]["S005"]["status"], "pending")

    def test_not_run_is_named_and_holds_nothing_open(self):
        def skipped(found):
            found["s006"]["checks"].update(G09="not run", R6="not run")
        result, states = self.run_judge(skipped)
        self.assertEqual([states["S006", "G09"], states["S006", "R6"]], ["not run", "not run"])
        self.assertEqual((result["status"], result["not_run"]), ("match", ["G09", "R6"]))
        for value, wanted in (("mismatch", "mismatch"), ("pending", "pending"), ("match", "match")):
            def judged(found):
                found["s006"]["checks"]["G09"] = value
            self.assertEqual(self.run_judge(judged)[1]["S006", "G09"], wanted)
        table = json.loads(json.dumps(TABLE))
        table["steps"]["S006"].append({"check": "N17", "not_run": "r", "closes": []})
        with self.assertRaisesRegex(ValueError, "cannot be declared not run"):
            c.judge({}, SHA, table)

    def test_the_drives_notes_are_carried_and_change_nothing(self):
        def noted(found):
            found["s006"]["notes"] = ["summary N21: differs"]
        result = self.run_judge(noted)[0]
        self.assertEqual((result["notes"], result["status"]), (["summary N21: differs"], "match"))

    def test_each_method_has_its_own_verdicts(self):
        def one_wrong(found):
            found["s006"]["methods"]["append"]["k_verdicts"]["K01"] = "FAIL"
        states = self.run_judge(one_wrong)[1]
        self.assertEqual([states["S006", f"K verdicts of the {m} method"] for m in ("log", "key", "append", "summary")],
                         ["match", "match", "mismatch", "match"])
        self.assertEqual(states["S005", "BM-01.c"], "match")  # S005 takes the log method only

    def test_evidence_that_does_not_count(self):
        for change, key in (
                (lambda f: f["s006"].update(sha="b" * 40), ("S005", "BM-01.c")),
                (lambda f: f["s004"].update(host_facts_sha256="0" * 64), ("S004", "case K01")),
                (lambda f: f["s005-postgres"].update(host="h"), ("S005", "removed_first_image_check")),
                (lambda f: f["s003"].update(cycles_completed=99), ("S003", "100 branch cycles")),
                (lambda f: f["s006"]["methods"]["log"]["k_verdicts"].pop("K19"), ("S005", "BM-01.c")),
                (lambda f: f["s004"]["cases"].pop(), ("S004", "case K19"))):
            self.assertEqual(self.run_judge(change)[1][key], "pending", key)
        for tamper, key in (("s004/cases.json", ("S004", "case K01")), ("s006/evidence", ("S006", "G10")),
                            ("s002/host-facts.txt", ("S002", "undo"))):
            self.assertEqual(self.run_judge(tamper=tamper)[1][key], "pending", tamper)
        self.assertEqual(self.run_judge(drop=("s003-bench",))[1]["S003", "undo"], "pending")


if __name__ == "__main__":
    unittest.main()
