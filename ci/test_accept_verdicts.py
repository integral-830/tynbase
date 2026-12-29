"""Correctness and timing are two verdicts. Pure tests: no host, server or database."""

import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import os
import subprocess
import sys
import time
import accept
import accept_s002
from accept_s004_drills import explain
import accept_s003
import accept_s004
from accept import verdicts
from accept_s004_checks import check_status, conditions, not_measured, two_verdicts, pending_checks


class Verdicts(unittest.TestCase):
    def test_a_timed_out_server_command_leaves_no_process_and_no_folder(self):
        with tempfile.TemporaryDirectory() as temporary:
            found = Path(temporary) / "found.json"
            program = f"""
import json, os, pathlib, signal, subprocess, sys, time
signal.signal(signal.SIGTERM, signal.SIG_IGN)
sleep = [sys.executable, "-c", "import time; time.sleep(60)"]
child = subprocess.Popen(sleep)
postmaster = subprocess.Popen(sleep, start_new_session=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
data = pathlib.Path(os.environ["TYN_PG_TMP"], "tynpg", "data")
data.mkdir(parents=True)
(data / "postmaster.pid").write_text(f"{{postmaster.pid}}\\n")
pathlib.Path({str(found)!r}).write_text(json.dumps([os.environ["TYN_PG_TMP"], child.pid, postmaster.pid]))
time.sleep(60)
"""
            with self.assertRaises(subprocess.TimeoutExpired):
                accept.run_server_command([sys.executable, "-c", program], temporary, dict(os.environ), 3, grace=1)
            folder, *pids = json.loads(found.read_text())
        self.assertFalse(Path(folder).exists())
        for pid in pids:
            for _ in range(100):
                try:
                    os.kill(pid, 0)
                except ProcessLookupError:
                    break
                time.sleep(0.05)
            else:
                self.fail(f"process {pid} is left")

    def test_an_unmeasured_rerun_after_undo_leaves_correctness_free_and_no_step_accepted(self):
        cases = [{"status": "match"} for _ in accept_s004.CASES]
        for step in ("S004", "S005"):
            checks = {name: {"status": "match"} for name in conditions(step)}
            checks["after_undo_budget_reruns"] = conditions(step)["after_undo_budget_reruns"]
            judged = two_verdicts(cases, checks, False, True)
            self.assertEqual(judged["correctness"], "match")
            self.assertNotEqual(judged["timing"], "match")
            self.assertNotEqual(check_status(cases, checks), "match")
            self.assertTrue(not_measured(step)[0].startswith("not measured: BM-0"))
        done = {"faults_pending": [], "pending_checks": [], "branch_verdicts_pending": []}
        for samples, wanted in (([], "not measured"), ([{}], "inconclusive")):
            judged = accept_s003.two_verdicts(done, {"samples": samples}, False, True)
            self.assertEqual(judged, {"correctness": "match", "timing": wanted})

    def test_each_side_is_judged_alone(self):
        self.assertEqual(verdicts(["match"], []), {"correctness": "match", "timing": "not measured"})
        self.assertEqual(verdicts(["match"], ["inconclusive", "match"]), {"correctness": "match", "timing": "inconclusive"})
        self.assertEqual(verdicts(["mismatch", "pending"], ["match"]), {"correctness": "mismatch", "timing": "match"})
        self.assertEqual(verdicts([], ["mismatch"]), {"correctness": "pending", "timing": "mismatch"})

    def test_s002_does_not_wait_for_the_timing_baseline(self):
        done = {"status": "match"}
        result = {"pending_checks": ["relative baseline"], "samples": [{"prepare_ns": 1}],
                  "stock_regression": done, "undo": done}
        self.assertEqual(accept_s002.two_verdicts({**result, "undo": {"status": "pending"}}, False)["correctness"],
                         "pending")
        self.assertEqual(accept_s002.two_verdicts(result, False), {"correctness": "match", "timing": "inconclusive"})
        result = {"pending_checks": ["relative baseline", "scratch seed checks"], "samples": []}
        self.assertEqual(accept_s002.two_verdicts(result, False), {"correctness": "pending", "timing": "not measured"})

    def test_s002_stock_checks_close_only_what_passed(self):
        result = {"pending_checks": [accept_s002.SUITE, accept_s002.CHECKER, accept_s002.UNDONE],
                  "stock_regression": {"status": "pending"}, "versions": {"postgresql": "18.7"}}
        options = SimpleNamespace(pg_bin="/pg")
        with patch.object(accept_s002, "stock_case", lambda *_: "match"), \
                patch.object(accept_s002, "previous_build", lambda *_, **__: {"status": "mismatch", "cases": {"all": "mismatch"}}):
            self.assertEqual(accept_s002.stock_checks(options, None, result, None), "mismatch")
        self.assertEqual(result["pending_checks"], [accept_s002.SUITE, accept_s002.UNDONE])

        def broken(*_, **__):
            raise OSError("gone")

        with patch.object(accept_s002, "stock_case", lambda *_: "mismatch"), \
                patch.object(accept_s002, "previous_build", broken):
            self.assertEqual(accept_s002.stock_checks(options, None, result, None), "mismatch")

    def test_s002_signing_refusals_must_each_refuse_for_their_own_reason(self):
        replies = ["no signature", "unknown signing key", "manifest bytes changed",
                   "signature does not match the manifest", "trusted keys cannot be read",
                   "signing key is open to other users", "no signing key"]
        def product(reasons):
            answers = [SimpleNamespace(returncode=0, stdout="ab\n", stderr="")] + [
                SimpleNamespace(returncode=4, stdout="", stderr=f"tynbase: seed_mismatch: {reason}\n")
                for reason in reasons]
            return lambda *_, **__: answers.pop(0)

        options = SimpleNamespace(tynbase="tynbase", pg_bin="/pg")
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            manifest = root / "manifest.json"
            manifest.write_text('{"format":"tyn-seed/1"}')
            Path(f"{manifest}.sig").write_text('{"signature":"00"}')
            for name, reasons in (("good", replies), ("bad", ["no signature"] * 7)):
                with patch.object(accept_s002, "ROOT", root), patch.object(accept_s002, "datasets", set), \
                        patch.object(accept_s002.subprocess, "run", product(list(reasons))):
                    if name == "good":
                        found = accept_s002.signing_checks(options, manifest, root / name)
                        self.assertEqual(found, {"status": "match", "refusals": 7, "independent": "pending"})
                    else:
                        with self.assertRaisesRegex(accept_s002.Stop, "seed signing"):
                            accept_s002.signing_checks(options, manifest, root / name)
                self.assertTrue((root / name / "signing.json").is_file())

    def test_s003_keeps_correctness_when_the_starts_are_slow(self):
        correct = {"branch_verdicts_pending": [], "faults_pending": [], "pending_checks": []}
        timing = {"samples": [1], "upper_ns": 9, "absolute_outcome": "mismatch"}
        self.assertEqual(accept_s003.two_verdicts(correct, timing, False, True),
                         {"correctness": "match", "timing": "mismatch"})
        self.assertEqual(accept_s003.two_verdicts(correct, {"samples": []}, True, False),
                         {"correctness": "mismatch", "timing": "not measured"})
        # Cases of later steps stay listed without holding the step back; a due case does.
        for left, expected in ((list(accept_s003.NOT_DUE), "match"), (["K01", "K15"], "pending")):
            self.assertEqual(accept_s003.two_verdicts({**correct, "branch_verdicts_pending": left}, timing, False,
                                                      True)["correctness"], expected)

    def test_the_checker_is_asked_for_cases_by_the_names_it_knows(self):
        def checker(command, *_, **__):
            known = command[-1] in (*accept.CASES, "all")
            return SimpleNamespace(returncode=0 if known else 2, stderr="",
                                   stdout=json.dumps({"status": "match" if known else "usage"}))

        with tempfile.TemporaryDirectory() as temporary, patch.object(accept, "run_server_command", checker):
            for case in ("K01", "K02", "K15", "all"):
                self.assertEqual(accept.stock_case(Path(temporary), case, Path(temporary), "/pg"), "match", case)

    def test_a_long_drill_error_keeps_its_last_line(self):
        said = explain(ValueError("the key database did not finish: " + "x" * 900 + " ERROR:  the real one"))
        self.assertIn("the key database", said)
        self.assertTrue(said.endswith("ERROR:  the real one"), said[-80:])

    def test_an_earlier_build_is_an_ancestor_from_before_the_step(self):
        def git(shallow="false", ancestor=0, holds=1):
            answers = {"rev-parse": (0, shallow), "merge-base": (ancestor, ""), "cat-file": (holds, "")}
            return lambda command, **_: SimpleNamespace(returncode=answers[command[3]][0],
                                                        stdout=answers[command[3]][1])

        for fake, expected in ((git(), None), (git(shallow="true"), "history"), (git(ancestor=1), "ancestor"),
                               (git(holds=0), "already holds")):
            with patch.object(accept.subprocess, "run", fake):
                found = accept.earlier_build_refusal("a" * 40, "S005")
            self.assertTrue(found is None if expected is None else expected in found, found)
        # S004 had its expected results before S003 was built: only its first product commit counts.
        with patch.object(accept.subprocess, "run", git(holds=1)):
            self.assertIn("already holds", accept.earlier_build_refusal("a" * 40, "S004"))

        def missing(command, **_):
            # HEAD holds the revision (exit 0); the step's first commit is missing from the checkout (exit 128).
            code, output = (0, "false") if command[3] == "rev-parse" else (0 if command[5] == "a" * 40 else 128, "")
            return SimpleNamespace(returncode=code, stdout=output)

        with patch.object(accept.subprocess, "run", missing):
            self.assertIn("cannot tell", accept.earlier_build_refusal("a" * 40, "S004"))

    def test_s004_and_s005_leave_timing_conditions_out_of_correctness(self):
        for step in ("S004", "S005"):
            checks = conditions(step)
            for name, check in checks.items():
                if not name.startswith(("BM-02.a", "BM-02.e", "BM-04.a", "BM-07", "component_replay", "five_mode", "after_undo")):
                    check["status"] = "match"
            cases = [{"status": "match"}]
            self.assertEqual(two_verdicts(cases, checks, False, True), {"correctness": "match", "timing": "not measured"})
            self.assertEqual(two_verdicts(cases, checks, False, False)["correctness"], "pending")
            checks["BM-02.a"]["status"] = "mismatch"
            self.assertEqual(two_verdicts(cases, checks, False, True), {"correctness": "match", "timing": "mismatch"})
            self.assertEqual(two_verdicts([{"status": "mismatch"}], checks, False, True)["correctness"], "mismatch")

    def test_the_component_replay_holds_the_timing_verdict_and_not_correctness(self):
        checks = conditions("S005")
        for check in checks.values():
            check["status"] = "match"
        checks["component_replay"]["status"] = "pending"
        self.assertEqual(two_verdicts([{"status": "match"}], checks, False, True),
                         {"correctness": "match", "timing": "inconclusive"})
        self.assertIn("component_replay", "".join(pending_checks(checks)))

    def test_no_reason_text_claims_acceptance(self):
        for step in ("S004", "S005"):
            self.assertNotIn("accepted", str(conditions(step)))


if __name__ == "__main__":
    unittest.main()
