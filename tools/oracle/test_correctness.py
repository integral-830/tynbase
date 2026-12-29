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
    put(found["s006"], "methods.log.k_verdicts", verdicts)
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

    def test_complete_evidence_closes_all_but_the_one_no_report_proves(self):
        result, states = self.run_judge()
        self.assertEqual([key for key, state in states.items() if state == "pending"],
                         [("S005", "branch_policy_verdicts")])
        self.assertEqual({step: value["status"] for step, value in result["steps"].items()},
                         {"S002": "match", "S003": "match", "S004": "match", "S005": "pending", "S006": "match"})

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
