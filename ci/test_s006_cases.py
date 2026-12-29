"""Pure tests for the S006 K-case runner. No SSH, server or database is started."""

import json
import subprocess
import sys
import tempfile
import threading
import unittest
import uuid
from contextlib import ExitStack
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import s006_backend
import s006_cases as cases
import s006_fixture
from accept_s006 import sha
from s006_host import Pending

BINDING = "tyn-s006-report-binding/1"
ATTEMPT = str(uuid.uuid4())
# Stands in for the independent drive: called with METHOD CASE DIR and options, it leaves truth.json for the marked clone.
DRIVE = """
import json, os, pathlib, shlex, sys, uuid
changes, digest, method, case, root, *options = json.loads(sys.argv[1]), *sys.argv[2:]
assert options[:3] == ["--db", "tyn_orders", "--host-facts"] and options[3].endswith("host-facts.txt")
assert os.environ["PGUSER"] == "tyn_control" and os.environ["PATH"].startswith("/pg:")
if case == "kill-K01":
    words = shlex.split(options[options.index("--command") + 1])
    assert words[-7:-4] == ["kill", method, "--run-dir"] and words[-3:] == ["{out}", "{attempt}", "{ack}"]
root = pathlib.Path(root)
marker = json.loads((root / "provisions" / method / f"{case}.json").read_text())
assert marker["attempt"] is None and os.environ["PGPORT"] == "50123" and os.environ["PGHOST"].endswith("socket")
folder = root / method / case
folder.mkdir(parents=True)
truth = {"format": "tyn-s006-truth/1", "method": method, "scenario": case, "attempt": str(uuid.uuid4()),
         "live_identity": marker["provision"]["identity"], "script_sha256": digest, **changes}
if "missing" not in changes:
    (folder / "truth.json").write_text(json.dumps(truth))
sys.exit(changes.get("exit", 0))
"""


def fake_drive(scenario, **changes):
    return [sys.executable, "-c", DRIVE, json.dumps(changes), cases.case_input(scenario)[0] or "none"]


def encoded(value):
    raw = str(value).encode()
    return ((23).to_bytes(4, "big") + len(raw).to_bytes(4, "big") + raw).hex()


def ledger_report(mode, key="7", last="1"):
    row = {"relation": 42, "encoded": encoded(key)}
    columns = [{"name": "id", "type_oid": 20}, {"name": "status", "type_oid": 23}, {"name": "pad", "type_oid": 25}]
    return {"format": "tyn-rival-facts/1", "mode": mode, "capture_status": "complete", "touched": [row],
            "differences": [row], "relations": [{"oid": 42, "schema": "public", "name": "orders", "columns": columns}],
            "keys": [{"key": row, "first": [key, "0", "p"], "last": [key, last, "p"]}]}


class FakeHost:
    """Records every call, and keeps each started clone present until its cell context ends."""

    def __init__(self, folder, report=ledger_report, fail=None):
        self.calls, self.live, self.report, self.fail, self.stuck = [], set(), report, fail, False
        self.context = {"run_id": "b" * 32, "sha": "c" * 40, "host_facts_sha256": "d" * 64,
                        "run_dir": str(folder / "run"), "root": str(folder / "root"), "target": {},
                        "build": {"seeds": {mode: {"seed_id": mode, "manifest_digest": "e" * 64}
                                            for mode in ("log", "key", "append", "summary")}}}
        for name in ("run", "root"):
            (folder / name).mkdir()

    def start(self, stack, request, _host, _pg_bin, mode, attempt, output, label):
        self.calls.append(("start", request["attempt"], attempt))
        self.live.add(attempt)
        stack.callback(self.live.discard, attempt)
        provision = {"format": "tyn-s006-provision/1", "event": "ready", "mode": mode, "attempt": attempt,
                     "dataset": f"tyn/workers/{attempt}", "port": 50123, "seed_manifest_digest": "e" * 64,
                     "identity": {"system_identifier": 7, "database": "tyn_orders", "server_start_us": 9,
                                  "data_directory": f"/tyn/workers/{attempt}/data"}}
        (output / f"{label}.json").write_text(json.dumps(provision))
        return SimpleNamespace(identity=attempt, port=50123, mode=mode, provision=provision, host=self,
                               socket=Path("/remote") / attempt / "socket",
                               command_response=lambda name, _: self.step(name),
                               clean=lambda: self.step("clean")), provision["dataset"]

    def step(self, name):
        self.calls.append((name,))
        if name == self.fail:
            raise subprocess.TimeoutExpired(name, 1)

    def call(self, _host, operation, request, timeout=None, program=None):
        self.step(operation)
        if operation == "_flushed":
            return "0/2A"
        return {}

    def ledger(self, _cell, _pg_bin, _mode, action, **_):
        self.step(action)
        if action == "seal" and self.report(_mode)["capture_status"] == "incomplete":
            raise ValueError("measured _ledger did not finish")

    def copy(self, cell, output):
        report = output / "report.json"
        report.write_text(json.dumps(self.report(cell.mode)))
        (output / "report-binding.json").write_text(json.dumps(
            {"format": BINDING, "attempt": cell.identity, "mode": cell.mode, "report_sha256": sha(report)}))

    def cleanup(self, _request):
        self.calls.append(("cleanup",))
        return {"absence_confirmed": not self.live and not self.stuck}

    def patched(self):
        stack = ExitStack()
        for name, value in (("remote", lambda _: (self, Path("/pg"))), ("start_cell", self.start),
                            ("host_call", self.call), ("ledger", self.ledger), ("copy_report", self.copy),
                            ("cleanup", self.cleanup)):
            stack.enter_context(patch.object(cases, name, value))
        stack.enter_context(patch.object(cases.time, "sleep", lambda _: None))
        stack.enter_context(patch.object(cases.reclaim, "__defaults__", (0,)))
        return stack

    def names(self):
        return [call[0] for call in self.calls]


class CaseRunner(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name).resolve()

    def test_every_due_case_has_an_input_and_a_supported_fault(self):
        self.assertEqual(len(cases.SCENARIOS), 17)
        for scenario in (*cases.SCENARIOS, "kill-K01"):
            digest, fault = cases.case_input(scenario)
            self.assertEqual(len(digest), 64)
            self.assertEqual(fault is not None, scenario in ("K13", "K14"))

    def test_a_case_is_graded_from_its_bound_report_and_never_repeated(self):
        host = FakeHost(self.folder)
        with host.patched():
            rows = cases.run_all(host.context, ["key"], ["K01"], fake_drive("K01"))
            self.assertEqual((rows["key/K01"]["status"], rows["key/K01"]["verdict"]), ("graded", "PASS"))
            self.assertEqual(host.names(), ["start", "start", "fence", "open", "seal", "clean", "clean", "cleanup"])
            self.assertEqual(cases.run_all(host.context, ["key"], ["K01"], fake_drive("K01")), rows)
            self.assertEqual(host.names().count("start"), 2)

    def test_a_key_outside_the_policy_fails(self):
        host = FakeHost(self.folder, lambda mode: ledger_report(mode, key="8"))
        with host.patched():
            row = cases.run_all(host.context, ["append"], ["K01"], fake_drive("K01"))["append/K01"]
        self.assertEqual((row["verdict"], row["reason"]), ("FAIL", "key_not_allowed"))

    def test_an_incomplete_ledger_report_is_unknown(self):
        host = FakeHost(self.folder, lambda mode: {"format": "tyn-rival-facts/1", "mode": mode,
                                                   "capture_status": "incomplete", "reason": "gap"})
        with host.patched():
            row = cases.run_all(host.context, ["summary"], ["K01"], fake_drive("K01"))["summary/K01"]
        self.assertEqual((row["status"], row["verdict"]), ("graded", "UNKNOWN"))

    def test_the_protection_cases_name_their_target_and_report_only_the_product_result(self):
        uncovered = {"capture_status": "incomplete", "reason": "gap"}
        for scenario, extra, report in (("P-ledger", ["--ledger", "tyn_capture.r_1"], {}),
                                        ("P-function", ["--function", "tyn_capture.capture_1_update"], {}),
                                        ("P-replica", [], {}), ("P-uncovered", [], uncovered)):
            folder = self.folder / scenario
            folder.mkdir()
            host = FakeHost(folder, lambda mode, report=report: {**ledger_report(mode, "8"), **report})
            host.call = lambda _host, operation, request, program=None, extra=extra: (
                extra[1] if operation == "_attacked" else {})
            command = fake_drive(scenario)
            with host.patched(), patch.object(cases.subprocess, "Popen", wraps=subprocess.Popen) as started:
                rows = cases.run_all(host.context, ["log", "summary"], [scenario], command)
            words = [str(word) for word in started.call_args.args[0]]
            self.assertEqual(words[words.index("--host-facts") + 2:], extra)
            self.assertEqual(list(rows), [f"summary/{scenario}"])
            path = folder / f"root/summary/{scenario}/report.json"
            if extra:
                self.assertEqual((rows[f"summary/{scenario}"]["status"], path.exists()), ("driven", False))
                self.assertNotIn("seal", host.names())
                continue
            saved = json.loads(path.read_text())
            self.assertEqual((saved["method"], saved["scenario"]), ("summary", scenario))
            self.assertEqual((saved["verdict"], saved["touched"]),
                             ("UNKNOWN", None) if report else (None, ["8"]))

    def test_the_named_cases_are_sealed_and_graded_and_n22_gets_the_ledger(self):
        host = FakeHost(self.folder)
        host.call = lambda _host, operation, request, program=None: (
            "tyn_capture.r_1" if operation == "_attacked" else {})
        for scenario in cases.NAMED[:-1]:
            with host.patched(), patch.object(cases.subprocess, "Popen", wraps=subprocess.Popen) as started:
                rows = cases.run_all(host.context, ["log", "key"], [scenario], fake_drive(scenario))
            words = [str(word) for word in started.call_args.args[0]]
            extra = ["--ledger", "tyn_capture.r_1"] if scenario == "N22" else []
            self.assertEqual(words[words.index("--host-facts") + 2:], extra)
            self.assertEqual(rows[f"key/{scenario}"]["status"], "graded")
            self.assertTrue((self.folder / f"root/key/{scenario}/report.json").is_file())
        self.assertEqual(tuple(f"log/{name}" in rows for name in ("N17", "N22", "N23")), (False, False, True))

    def test_g10_also_runs_capture_off_which_is_not_sealed_or_graded(self):
        host = FakeHost(self.folder)
        with host.patched():
            rows = cases.run_all(host.context, ["log"], ["G10"], fake_drive("G10"))
        self.assertEqual({key: row["status"] for key, row in rows.items()},
                         {"off/G10": "driven", "log/G10": "graded"})
        self.assertFalse((self.folder / "root/off/G10/report.json").exists())
        self.assertEqual([name for name in host.names() if name in ("seal", "open")], ["seal"])

    def test_capture_off_runs_both_n21_cases_and_rows_already_there_do_not_block_them(self):
        methods, every = cases.MODES[1:], (*cases.SCENARIOS, *cases.PROTECTIONS, *cases.NAMED)
        made = cases.planned(methods, every)
        self.assertEqual([name for method, name in made if method == "off"],
                         ["N21-cascade", "N21-double_set_null", "G10"])
        for method in methods:
            skipped = set() if method in cases.RIVALS else set(cases.TRIGGER_ONLY)
            self.assertEqual({name for found, name in made if found == method}, set(every) - skipped)
        host, names = FakeHost(self.folder), ["N21-cascade", "N21-double_set_null"]
        summary = Path(host.context["run_dir"]) / "kcases.json"
        summary.parent.mkdir(exist_ok=True)
        summary.write_text(json.dumps({f"log/{name}": {"status": "graded"} for name in names}))
        with host.patched():
            rows = cases.run_all(host.context, ["log"], names, fake_drive(names[0]))
        self.assertEqual([rows[f"off/{name}"]["status"] for name in names], ["driven", "driven"])
        self.assertFalse((self.folder / "root/off/N21-cascade/report.json").exists())
        self.assertFalse((self.folder / "root/log/N21-cascade").exists())  # the recorded row was left alone

    def side_by_side(self, host, scenarios, run_case, jobs=3):
        with host.patched(), patch.object(cases, "run_case", run_case):
            return cases.run_all(host.context, ["log"], scenarios, [], jobs=jobs)

    def test_clones_are_opened_and_destroyed_one_at_a_time_while_drives_run_beside_each_other(self):
        host, busy, most, driving = FakeHost(self.folder), [], [], threading.Barrier(2, timeout=30)

        def exclusive(step):
            def held(*args, **kwargs):
                busy.append(step)
                most.append(len(busy))
                threading.Event().wait(0.02)
                busy.pop()
                return step(*args, **kwargs)
            return held

        start = host.start

        def opened(*args):
            cell, dataset = start(*args)
            cell.clean = exclusive(lambda: None)
            return cell, dataset

        def drive(_command, context, *_):
            if Path(context["run_dir"]).name != "alone":
                driving.wait()  # breaks, and fails both, unless two drives are inside at once
            raise Pending("no truth")

        host.start = exclusive(opened)
        with host.patched(), patch.object(cases, "drive", drive), patch.object(cases, "provision_trial"), \
                patch.object(cases, "reclaim", exclusive(lambda _: None)):
            rows = cases.run_all(host.context, ["log"], ["K01", "K02"], [], jobs=2)
        self.assertEqual({row["reason"] for row in rows.values()}, {"no truth"})
        self.assertGreaterEqual(len(most), 6)
        self.assertEqual(max(most), 1)

    def test_the_planned_verdicts_come_from_the_fixtures(self):
        for scenario, verdict in (("K01", "PASS"), ("K02", "FAIL"), ("N17", "UNKNOWN"), ("N21-cascade", "FAIL"),
                                  ("N21-double_set_null", "FAIL"), ("N22", "FAIL"), ("N23", "FAIL"),
                                  ("P-uncovered", "UNKNOWN"), ("P-replica", "PASS")):
            self.assertEqual(cases.planned_verdict(scenario), verdict, scenario)

    def test_a_case_off_its_planned_verdict_beside_others_is_run_again_alone_and_both_are_kept(self):
        host, ran, together = FakeHost(self.folder), [], threading.Barrier(2, timeout=30)

        def run_case(context, method, scenario, _command, leg=None):
            alone = Path(context["run_dir"]).name == "alone"
            ran.append((scenario, alone, Path(context["root"]).name))
            if not alone and scenario in ("K01", "K02"):
                together.wait()
            # K02 is planned FAIL: it stays as it is. K01 is planned PASS and fails only beside K02.
            verdict = "FAIL" if scenario == "K02" or scenario == "K01" and not alone else "PASS"
            return {"verdict": verdict, "reason": None, "note": None}

        rows = self.side_by_side(host, ["K01", "K02", "G10"], run_case, jobs=2)
        self.assertEqual((rows["log/K01"]["verdict"], rows["log/K01"]["alone"]["verdict"]), ("FAIL", "PASS"))
        self.assertIn("counts as open", rows["log/K01"]["rerun"])
        self.assertEqual(rows["log/K02"]["beside"], ["log/K01"])
        self.assertNotIn("alone", rows["log/K02"])
        self.assertEqual([entry for entry in ran if entry[1]], [("K01", True, "root-alone")])
        self.assertEqual([entry[0] for entry in ran[-2:]], ["G10", "G10"])  # off and log, after everything else
        self.assertEqual(rows["log/G10"]["beside"], [])
        self.assertEqual(json.loads((self.folder / "run/kcases.json").read_text()), rows)

    def test_a_leftover_lets_the_running_case_end_and_starts_no_further_one(self):
        host, ran, together, left = FakeHost(self.folder), [], threading.Barrier(2, timeout=30), threading.Event()

        def run_case(_context, _method, scenario, _command, leg=None):
            ran.append(scenario)
            together.wait()
            if scenario == "K01":
                left.set()
                raise cases.Leftover("a clone remains")
            left.wait(30)
            threading.Event().wait(0.2)
            return {"verdict": "PASS", "reason": None, "note": None}

        with self.assertRaises(cases.Leftover):
            self.side_by_side(host, ["K01", "K02", "K03"], run_case, jobs=2)
        rows = json.loads((self.folder / "run/kcases.json").read_text())
        self.assertEqual(sorted(ran), ["K01", "K02"])
        self.assertEqual((rows["log/K01"]["status"], rows["log/K02"]["verdict"]), ("pending", "PASS"))
        self.assertNotIn("log/K03", rows)

    def test_an_interrupted_case_is_reclaimed_before_any_case_runs_beside(self):
        host = FakeHost(self.folder)
        (self.folder / "run/log/K02").mkdir(parents=True)

        def run_case(*_):
            host.calls.append(("case",))
            return {"verdict": "PASS", "reason": None, "note": None}

        rows = self.side_by_side(host, ["K01", "K02", "K06"], run_case)  # K01 and K06 are planned PASS
        self.assertEqual(host.names(), ["cleanup", "case", "case"])
        self.assertIn("interrupted", rows["log/K02"]["reason"])

    def test_no_second_case_starts_below_the_memory_floor(self):
        host, at_once, now = FakeHost(self.folder), [], []

        def run_case(*_):
            now.append(1)
            at_once.append(len(now))
            threading.Event().wait(0.02)
            now.pop()
            return {"verdict": "PASS", "reason": None, "note": None}

        with host.patched(), patch.object(cases, "run_case", run_case), patch.object(cases, "free_mib", lambda: 10):
            rows = cases.run_all(host.context, ["log"], ["K01", "K02", "K03"], [], jobs=3, memory_floor=11)
        self.assertEqual((len(rows), max(at_once)), (3, 1))

    def test_r4_is_recorded_for_five_cases_on_a_copy_of_a_capture_off_clone(self):
        host, ran = FakeHost(self.folder), []
        (self.folder / "run/host-facts.txt").write_text("host\n")

        def run(words, **options):
            ran.append([str(word) for word in words])
            if "--output" in words:
                case = words[words.index("--output") - 5].upper()
                status = "incomplete" if case == "K05" else "observed"
                Path(words[-1]).write_text(json.dumps({
                    "format": "tyn-local-control/1", "rival": "R4", "case": case, "status": status,
                    "product_verdict": None, "prevention_verdict": "blocked", "setup_ns": 2_000_000_000,
                    "sha": "c" * 40, "host_facts_sha256": "d" * 64}))
                self.assertIn("dbname=tyn_r4_", Path(options["env"]["PGSERVICEFILE"]).read_text())
            return SimpleNamespace(returncode=0)

        with host.patched(), patch.object(cases.subprocess, "run", run):
            rows = cases.run_r4(host.context)
        self.assertEqual([row["status"] for row in rows.values()], ["recorded"] * 4 + ["pending"])
        report = json.loads((self.folder / "root/r4/K01/report.json").read_text())
        self.assertEqual((report["sha"], report["host_facts_sha256"], report["setup_seconds"]),
                         ("c" * 40, "d" * 64, 2.0))
        self.assertTrue(ran[0][-1].startswith('CREATE DATABASE "tyn_r4_'))
        self.assertEqual(host.live, set())

    def test_the_seed_loader_creates_the_case_tables(self):
        with patch.object(s006_fixture.platform, "system", lambda: "Linux"), \
                patch.object(s006_fixture.subprocess, "run") as ran:
            s006_fixture.main()
        loaded = [call.args[0][-1] for call in ran.call_args_list[2:]]
        self.assertEqual([path.parent.name for path in loaded], ["N21", "N23", "G10"])
        self.assertTrue(all(path.is_file() for path in loaded))

    def test_the_witness_is_another_clone_without_a_verdict(self):
        host = FakeHost(self.folder)
        with host.patched():
            rows = cases.run_all(host.context, ["append"], ["K05", "K05-witness"], fake_drive("K05"))
        self.assertEqual(rows["append/K05-witness"]["status"], "witnessed")
        self.assertNotIn("verdict", rows["append/K05-witness"])
        self.assertFalse((self.folder / "root/append/K05-witness/report.json").exists())
        homes = {json.loads((self.folder / f"root/provisions/append/{name}.json").read_text())
                 ["provision"]["identity"]["data_directory"] for name in ("K05", "K05-witness")}
        self.assertEqual(len(homes), 2)

    def test_a_client_timeout_is_named_at_the_log_seal(self):
        host = FakeHost(self.folder)
        with host.patched():
            for scenario in ("K13", "K01"):
                cases.run_all(host.context, ["log"], [scenario], fake_drive(scenario))
        self.assertEqual([name for name in host.names() if name.startswith("seal")], ["seal client_timeout", "seal"])
        session = (cases.ROOT / "crates/tyn-cli/src/cell_session.rs").read_text()
        self.assertIn('"seal" | "seal client_timeout"', session)

    def test_a_failed_or_timed_out_case_is_cleaned_and_stays_pending(self):
        for number, step in enumerate(("open", "seal", "clean")):
            with self.subTest(step=step):
                folder = self.folder / str(number)
                folder.mkdir()
                host = FakeHost(folder, fail=step)
                with host.patched():
                    row = cases.run_all(host.context, ["append"], ["K01"], fake_drive("K01"))["append/K01"]
                self.assertEqual(row["status"], "pending")
                self.assertNotIn("verdict", row)
                self.assertEqual((host.names()[-1], host.live), ("cleanup", set()))
                self.assertFalse((folder / "root/append/K01/report.json").exists())

    def test_without_a_matching_truth_the_case_is_pending(self):
        for number, changes in enumerate(({"missing": True}, {"exit": 3}, {"script_sha256": "0" * 64},
                                          {"format": "tyn-s006-execution/1"}, {"live_identity": {}})):
            with self.subTest(changes=changes):
                folder = self.folder / str(number)
                folder.mkdir()
                host = FakeHost(folder)
                with host.patched():
                    row = cases.run_all(host.context, ["append"], ["K01"], fake_drive("K01", **changes))["append/K01"]
                self.assertEqual(row["status"], "pending")
                self.assertNotIn("seal", host.names())
                self.assertEqual((host.names()[-1], host.live), ("cleanup", set()))
                self.assertFalse((folder / "root/append/K01/report.json").exists())

    def test_leftovers_stop_the_run_before_the_next_case(self):
        host = FakeHost(self.folder)
        host.stuck = True
        with host.patched(), self.assertRaises(cases.Leftover):
            cases.run_all(host.context, ["append"], ["K01", "K02"], fake_drive("K01"))
        rows = json.loads((self.folder / "run/kcases.json").read_text())
        self.assertEqual(list(rows), ["append/K01"])
        self.assertEqual(rows["append/K01"]["status"], "pending")

    def test_an_interrupted_case_is_reclaimed_and_not_rerun(self):
        host = FakeHost(self.folder)
        (self.folder / "run/append/K01").mkdir(parents=True)
        with host.patched():
            row = cases.run_all(host.context, ["append"], ["K01"], fake_drive("K01"))["append/K01"]
        self.assertEqual((row["status"], host.names()), ("pending", ["cleanup"]))

    def killed(self, found):
        """Drive a kill case: the first method call is killed holding the seal, the second recovers it."""
        host, held = FakeHost(self.folder), []
        out, ack = self.folder / "out.json", self.folder / "ack.json"

        class Killed(BaseException):
            pass

        class Held:
            def wait(self, timeout):
                raise Killed

            def kill(self):
                host.calls.append(("released",))

        def hold(_host, request):
            host.calls.append(("hold", request["mode"]))
            return Held()

        def call(_host, operation, request, timeout=None, program=None):
            host.step(operation if operation != "_ledger" else request["action"])
            return "0/2A" if operation == "_flushed" else found

        def drive(_command, _context, method, _scenario, cell, *_):
            held.append(cell.identity)
            with self.assertRaises(Killed):
                cases.kill(host.context, method, out, ATTEMPT, ack)
            self.assertEqual(json.loads(ack.read_text()), {"attempt": ATTEMPT, "commit_lsn": "0/2A"})
            self.assertFalse(out.exists())
            cases.kill(host.context, method, out, ATTEMPT, ack)
            with self.assertRaisesRegex(ValueError, "another attempt"):
                cases.kill(host.context, method, out, str(uuid.uuid4()), ack)

        def bound(_root, _method, _scenario, _attempt):
            return {"provision": {}}

        with host.patched(), patch.object(cases, "drive", drive), patch.object(cases, "hold_seal", hold), \
                patch.object(cases, "host_call", call), patch.object(cases, "bind_execution", bound), \
                patch.object(cases, "bound_capture", lambda _binding, path: json.loads(path.read_text())), \
                patch.object(cases, "grade_capture", lambda capture, *_: ("PASS", None, ["7"])
                             if capture["capture_status"] == "complete" else ("UNKNOWN", None, None)):
            row = cases.run_all(host.context, ["append"], ["kill-K01"], [])["append/kill-K01"]
        self.assertEqual(row, {"status": "driven"})
        self.assertEqual(host.names(), ["start", "open", "hold", "_flushed", "released", "read", "clean", "cleanup"])
        result = json.loads(out.read_text())
        self.assertEqual((result["attempt"], result["capture_attempt"]), (ATTEMPT, held[0]))
        return result

    def test_a_killed_attempt_is_read_again_and_answers_from_that_read(self):
        result = self.killed({"status": "sealed"})
        self.assertEqual((result["status"], result["verdict"], result["touched"]), ("complete", "PASS", ["7"]))

    def test_a_killed_attempt_that_cannot_be_read_is_unknown_with_the_reason(self):
        result = self.killed({"status": "unread", "reason": "the reader exited 1 without a report"})
        self.assertEqual((result["status"], result["verdict"], result["reason"]),
                         ("incomplete", "UNKNOWN", "the reader exited 1 without a report"))

    def test_the_log_kill_case_holds_the_seal_kills_the_session_and_reaps_its_clone(self):
        host, sent = FakeHost(self.folder), []
        start = host.start

        def started(*args):
            cell, dataset = start(*args)
            cell.command_response = lambda name, event: sent.append((name, event)) or {"pid": 4242}
            return cell, dataset

        host.start = started

        def drive(_command, _context, method, scenario, _cell, _pg, output, _words, during):
            during()
            self.assertEqual(sent, [])
            (output / "seal-wanted.json").write_text("{}")
            during()
            during()
            raise cases.Pending("stop here")

        with host.patched(), patch.object(cases, "drive", drive):
            cases.run_all(host.context, ["log"], ["kill-K01"], [])
        self.assertEqual(sent, [("seal hold", "held")])
        self.assertIn("_reap", host.names())
        self.assertNotIn("clean", host.names())

    def test_the_kill_call_of_the_log_method_kills_the_session_before_it_acknowledges(self):
        host, ran = FakeHost(self.folder), []
        ack = self.folder / "ack.json"
        folder = self.folder / "run/log/kill-K01"
        folder.mkdir(parents=True)
        (folder / "held.json").write_text(json.dumps({"work": "/remote/x"}))
        (folder / "seal-held.json").write_text(json.dumps({"pid": 4242}))
        host.command = lambda *words: list(words)
        marker = {"attempt": None, "capture_attempt": "a" * 32, "provision": {"port": 50123}}
        stop = RuntimeError("the drive killed it")

        def sleep(_):
            raise stop

        with host.patched(), patch.object(cases, "data", lambda path: marker if "provisions" in str(path)
                                          else json.loads(path.read_text())), \
                patch.object(cases.subprocess, "run",
                             lambda words, **_: ran.append((words, ack.exists()))), \
                patch.object(cases.time, "sleep", sleep), self.assertRaisesRegex(RuntimeError, "drive killed"):
            cases.kill(host.context, "log", self.folder / "out.json", ATTEMPT, ack)
        self.assertEqual(ran, [(["kill", "-KILL", "4242"], False)])
        self.assertEqual(json.loads(ack.read_text())["commit_lsn"], "0/2A")

    def test_a_killed_log_attempt_is_unknown_only_when_nothing_was_captured(self):
        work = self.folder / "work"
        work.mkdir()
        request = {"attempt": "a" * 32, "port": 50123, "may_be_missing": True}
        with patch.object(s006_backend, "measured_cell", lambda *_: (work, "tyn/workers/x")), \
                patch.object(s006_backend, "measured_clock", lambda: {}), \
                patch.object(s006_backend, "helper_cpu_ns", lambda: 0), \
                patch.object(s006_backend, "bind_report") as bound:
            self.assertEqual(s006_backend.publish_log(request)["status"], "unread")
            (work / "capture.json").write_text("{}")
            self.assertNotIn("status", s006_backend.publish_log(request))
        self.assertEqual((work / "report.json").read_text(), "{}")
        bound.assert_called_once()

    def test_the_drive_is_given_the_kill_command(self):
        host = FakeHost(self.folder)
        with host.patched():
            row = cases.run_all(host.context, ["append"], ["kill-K01"], fake_drive("kill-K01"))["append/kill-K01"]
        self.assertEqual(row, {"status": "driven"})

    def test_a_timed_out_drive_is_asked_to_stop_and_nothing_is_sealed(self):
        host, marker = FakeHost(self.folder), self.folder / "stopped"
        command = [sys.executable, "-c", "import pathlib, signal, sys, time\n"
                   f"signal.signal(signal.SIGTERM, lambda *_: (pathlib.Path({str(marker)!r}).touch(), sys.exit(4)))\n"
                   "time.sleep(60)"]
        with host.patched(), patch.object(cases, "DRIVE_LIMIT_S", 2):
            row = cases.run_all(host.context, ["append"], ["K01"], command)["append/K01"]
        self.assertTrue(marker.exists())
        self.assertEqual(row["status"], "pending")
        self.assertNotIn("seal", host.names())
        self.assertEqual(host.live, set())

    def test_a_cleanup_error_ends_the_run_and_records_it(self):
        host = FakeHost(self.folder)

        def broken(_request):
            raise ValueError("invalid trial inventory")

        with host.patched(), patch.object(cases, "cleanup", broken), self.assertRaises(cases.Leftover):
            cases.run_all(host.context, ["append"], ["K01", "K02"], fake_drive("K01"))
        recovery = json.loads((self.folder / "run/append/K01/recovery.json").read_text())
        self.assertEqual((recovery["absence_confirmed"], recovery["error"]), (False, "ValueError"))
