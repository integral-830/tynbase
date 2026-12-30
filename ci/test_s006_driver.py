"""Pure protocol and statistics tests for the measured backend driver."""

import io
from types import SimpleNamespace
from contextlib import nullcontext, redirect_stderr, redirect_stdout
import json
import os
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import accept_s006
import s006_backend
from accept import ROOT as REPO, Stop
from test_accept_s006 import facts_text
from accept_s006 import CHECKS, PAIRS, pair_run, main as accept_main, RIVALS, MODES, long_spec, schedule, sha, stage, workload_stages
from s006_driver import (WORKLOADS, seal_look, stage_modes, stage_rows, Pending, main, measured_bounds, p1_metrics, reference_ratio, seal_bounds,
                        seal_time, verify_report, reference_evidence)


def report_evidence(root, context, attempt):
    mode = context["mode"]
    if mode == "log":
        key = {"relation": 42, "key": "00"}
        capture = {"format": "tyn-capture/1", "attempt": attempt, "script_status": "completed",
                   "frames": [{"kind": "commit"}], "keys": [{**key, "first": ["0"], "last": ["1"]}]}
    else:
        key = {"relation": 42, "encoded": "00"}
        capture = {"format": "tyn-rival-facts/1", "mode": mode, "capture_status": "complete",
                   "relations": [{"oid": 42, "name": "orders"}], "keys": [{"key": key, "first": ["0"], "last": ["1"]}]}
    capture.update(touched=[key], differences=[key])
    report = root / "report.json"
    report.write_text(json.dumps(capture))
    binding = {key: context[key] for key in ("run_id", "sha", "host_facts_sha256", "mode")}
    binding.update(attempt=attempt, report_sha256=sha(report))
    truth = root / "truth.json"
    truth.write_text(json.dumps({**binding, "status": "complete", "observations": [{"row": "synthetic"}]}))
    transcript = root / "transcript.json"
    transcript.write_text(json.dumps({**binding, "status": "match", "checks": [{"name": "synthetic", "status": "match"}],
                                      "truth_sha256": sha(truth)}))
    oracle = root / "oracle.json"
    oracle.write_text(json.dumps({**binding, "format": "tyn-s006-report-verification/1", "status": "match",
                                   "artifacts": {"truth.json": sha(truth), "transcript.json": sha(transcript)}}))
    return {**binding, "oracle_sha256": sha(oracle)}


class Backend:
    # 1100 commits/s with 8 clients, 900 with 1, and a faster 32 that must not be picked.
    samples = [{"clients": 8, "committed": 11, "elapsed_ns": 10_000_000},
               {"clients": 1, "committed": 18, "elapsed_ns": 20_000_000},
               {"clients": 32, "committed": 50, "elapsed_ns": 10_000_000}]

    def __init__(self, bad_clock=False, cleanup=True):
        self.requests = []
        self.bad_clock = bad_clock
        self.cleanup = cleanup

    def __call__(self, _executable, operation, context):
        self.requests.append((operation, context.copy()))
        receipt = {"run_id": context["run_id"], "status": "recorded"}
        if "attempt" in context:
            receipt["attempt"] = context["attempt"]
        match operation:
            case "calibration":
                return {**receipt, "complete": True, "absence_confirmed": True,
                        "samples": self.samples}
            case "trial":
                prepared = {"clock": "boot-1", "clones": [f"{context['attempt']}-{index}"
                                                          for index in range(context["trials"])]}
                load = {"outcome": "verified"}
                if context["mode"] == "off":
                    return {**receipt, "prepared": prepared, "load": load}
                directory = Path(context["artifact_dir"])
                (directory / "seal-batch.json").write_text(json.dumps({"clock": "boot-1", "seal_ns": 700}))
                reports = []
                for index, attempt in enumerate(prepared["clones"]):
                    output = directory / str(index)
                    output.mkdir()
                    (output / "seal-clock.json").write_text(json.dumps({"clock": "boot-1", "seal_ns": 800,
                                                                       "fsynced_ns": 1100}))
                    reports.append(report_evidence(output, context, attempt))
                seal = {**receipt, "outcome": "verified", "reports": reports,
                        "seal_clock": "boot-1", "report_clock": "boot-2" if self.bad_clock else "boot-1",
                        "seal_request_ns": 700, "report_fsynced_ns": 1100}
                return {**receipt, "prepared": prepared, "load": load, "seal": seal}
            case "cleanup":
                return {**receipt, "absence_confirmed": self.cleanup}
            case "references":
                return {**receipt, "status": "pending"}
        raise AssertionError(operation)


def made_up_pairs(root, facts=None, choice="log", head="a" * 40):
    """Complete folders of pairs a, b and c, good in every row, made by the real runner and driver from a fake
    backend. Nothing in them is a measurement. choice is the ledger --join will name: "log" or "key". facts is
    the host facts file of the correctness host, pair c's by default."""
    backend = Backend()
    executable = root / "backend"
    executable.touch(mode=0o700)
    driver = Path(__file__).with_name("s006_driver.py")

    def measured(executable_, operation, context):
        receipt = backend(executable_, operation, context)
        if operation == "trial":
            receipt["load"].update(offered_rate=context.get("offered_rate"), latency_ns=[100],
                                   committed_rows=2, cpu_ns=80, wal_bytes=40, cpu_end_ns=80)
            if "seal" in receipt:
                receipt["seal"]["cpu_with_seal_ns"] = 90
                if choice == "log" and context["mode"] != "log":  # a ledger twice as slow to seal as the log
                    directory = Path(context["artifact_dir"])
                    for stamp in directory.glob("*/seal-clock.json"):
                        stamp.write_text(json.dumps({"clock": "boot-1", "seal_ns": 800, "fsynced_ns": 2300}))
                    receipt["seal"]["report_fsynced_ns"] = 2300
        return receipt

    def figures(request, load, sealed):
        return {"committed": 100_000, "mean_ns": 100, "median_ns": 100, "p99_ns": 100, "cpu_per_commit": 10,
                "total_cpu_per_row": 10, "wal_bytes_per_row": 1}

    def call(_driver, request, receipt, _timeout, _directory):
        return main(["--request", str(request), "--receipt", str(receipt)])

    def starts(options, folder, common):
        with patch("accept_s006.Remote.helper"), patch("accept_s006.run_once",
                                                       return_value=({"client_ready_ns": 10**9}, [])):
            real_starts(options, folder, common)

    real_starts = accept_s006.branch_starts
    environment = {"TYN_S006_BACKEND": str(executable), "TYN_S006_UNRELATED_RATE": "1"}
    with (patch.dict(os.environ, environment), patch("s006_driver.run_backend", side_effect=measured),
          patch("s006_driver.p1_metrics", side_effect=figures), patch("accept_s006.branch_starts", starts)):
        for number_, pair in enumerate(PAIRS, 1):
            folder = root / pair
            folder.mkdir()
            (folder / "host-facts.txt").write_text(facts_text(mark=f"tyn-reduced {pair}"))
            common = {"step": "S006", "run_id": str(number_) * 32, "sha": head, "host": "H1-8",
                      "host_facts_sha256": sha(folder / "host-facts.txt"), "fixture_seed": 20260926,
                      "measured_versions": {}, "driver_sha256": sha(driver), "host_pair": pair}
            (folder / "common.json").write_text(json.dumps(common))
            options = SimpleNamespace(pair=pair, resume=None, p1_pairs=30, sample_pairs=None, p1_seconds=120,
                                      p1_warmup=30, seal_pairs=100, measured="m", remote_root="/r",
                                      pg_bin="/pg", host="H1-8", seed="s006-log")
            ended = pair_run("driver", folder, {**common, "target": Driver.common["target"]}, options, 10, {},
                             run=call)
            (folder / "run.json").write_text(json.dumps(ended))
    return Made(root, head, driver, facts or root / "c/host-facts.txt")


class Made:
    def __init__(self, root, head, driver, facts):
        self.root, self.head, self.driver, self.facts = root, head, driver, facts
        self.folders = {pair: root / pair for pair in PAIRS}
        self.count = 0

    def oracle(self, choice, checks):
        """A stand-in for the judge's file. The judge's own test builds it with receipts.py build."""
        self.count += 1
        folder = self.root / f"oracle-{self.count}"
        folder.mkdir()
        frozen = json.loads((REPO / "tests/cases/S006/expected.json").read_text())
        verdict = {case: json.loads((REPO / "fixtures/kcases" / f"{case.lower()}.json").read_text())
                   ["runs"][0]["verdict"] for case in frozen["required_k_cases"]}
        negative = {"N21": "FAIL", "N23": "FAIL", "N17": "UNKNOWN", "N22": "FAIL"}
        raw = folder / "stand-in.txt"
        raw.write_text("not an observation\n")
        path = folder / "oracle.json"
        path.write_text(json.dumps({
            "sha": self.head, "host_facts_sha256": sha(self.facts), "artifacts": {raw.name: sha(raw)},
            "choice": choice,
            "checks": {**dict.fromkeys(CHECKS, "match"), "G09": "not run", "R6": "not run", "R4": "recorded",
                       **checks},
            "methods": {mode: {"k_verdicts": verdict, "negative_verdicts": negative} for mode in MODES[1:]}}))
        return path

    def join(self, oracles=("log", "key"), checks=None, oracle_files=None):
        """Run --join as the command does. oracle_files replaces the stand-in oracle files."""
        files = oracle_files or [self.oracle(choice, checks or {}) for choice in oracles]
        arguments = ["--host", "H1-8", "--host-facts", str(self.facts), "--driver", str(self.driver), "--join",
                     *(str(self.folders[pair]) for pair in PAIRS)]
        for path in files:
            arguments += ["--oracle-evidence", str(path)]
        self.count += 1
        results = self.root / f"joined-{self.count}"
        results.mkdir()
        (results / "tests").symlink_to(REPO / "tests")
        (results / "fixtures").symlink_to(REPO / "fixtures")
        printed = io.StringIO()

        def call(_driver, request, receipt, _timeout, _directory):
            return main(["--request", str(request), "--receipt", str(receipt)])

        with (patch("accept_s006.ROOT", results), patch("accept_s006.clean_head", return_value=self.head),
              patch("accept_s006.run_driver", side_effect=call), patch.dict(os.environ), redirect_stdout(printed),
              redirect_stderr(io.StringIO())):
            os.environ.pop("TYN_S006_BACKEND", None)
            accept_main(arguments)
        folder = Path(json.loads(printed.getvalue())["results"])
        return json.loads((folder / "run.json").read_text())


class Driver(unittest.TestCase):
    common = {"run_id": "a" * 32, "sha": "b" * 40, "host": "H1-S", "host_facts_sha256": "0" * 64,
              "target": {"measured_alias": "fake", "remote_root": "/repo", "pg_bin": "/pg"}}
    seal_spec = {"trials": 8, "schedule": schedule(2, MODES[1:]), "fresh_clones": True, "reuse_sessions": True,
                 "seal_start": "seal_request", "seal_end": "durable_report_fsynced",
                 "oracle_verification": "outside_timer"}

    def call(self, _driver, request, receipt, _timeout, _directory):
        return main(["--request", str(request), "--receipt", str(receipt)])

    def test_a_stopped_stage_keeps_finished_pairs_and_redoes_the_part_pair(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            executable = root / "backend"
            executable.touch(mode=0o700)
            backend, trials = Backend(), []

            def stops(executable_, operation, context):
                if operation == "trial":
                    trials.append(context)
                    if len(trials) == 4 + 3:  # in the second pair
                        raise SystemExit("stopped")
                return backend(executable_, operation, context)

            def seen_marks(executable_, operation, context):
                if operation == "trial":
                    self.assertTrue((root / "timed").exists())
                return backend(executable_, operation, context)

            spec = {**self.seal_spec, "trials": 1, "schedule": schedule(3, MODES[1:])}
            environment = {"TYN_S006_BACKEND": str(executable), "TYN_S006_MARK_DIR": str(root),
                           "TYN_S006_COPY_WAIT_S": "0"}
            with patch.dict(os.environ, environment), patch("s006_driver.run_backend", side_effect=stops):
                with self.assertRaises(SystemExit):
                    stage("driver", root, self.common, "P1D-1", spec, 10, {}, self.call)
            self.assertFalse((root / "timed").exists())
            first = {path.parent.name: path.read_bytes() for path in root.glob("P1D-1/*/leg.json")}
            cut = next(path for path in (root / "P1D-1").iterdir() if path.is_dir() and path.name not in first)
            (cut / "leg.part").write_text('{"sess')  # killed while the record of a leg was being written
            self.assertEqual(len(first), 4 + 2)
            (root / "copying").touch()  # an old copy mark does not stop the run
            with patch.dict(os.environ, environment), patch("s006_driver.run_backend", side_effect=seen_marks):
                done = stage("driver", root, self.common, "P1D-1", spec, 10, {}, self.call, resume=True)
                ran = len(backend.requests)
                again = stage("driver", root, self.common, "P1D-1", spec, 10, {}, self.call, resume=True)
            self.assertEqual((again, len(backend.requests)), (done, ran), "a recorded stage is not run again")
            self.assertEqual([(leg["pair"], leg["mode"]) for leg in done["legs"]],
                             [(pair, mode) for pair, order in enumerate(spec["schedule"], 1) for mode in order])
            kept = [leg["attempt"] for leg in done["legs"]]
            self.assertEqual(set(kept[:4]) - set(first), set(), "the finished pair is not run again")
            self.assertEqual(set(kept[4:]) & set(first), set(), "no leg of the part pair is carried over")
            self.assertEqual(len(done["discarded"]), 3, "two legs of the part pair and the interrupted one")
            self.assertEqual({name: (root / "P1D-1" / name / "leg.json").read_bytes() for name in first}, first)
            self.assertEqual(list(root.glob("P1D-1/*/leg.part")), [cut / "leg.part"], "finished legs leave none")
            with self.assertRaisesRegex(Stop, "other settings"):
                stage("driver", root, self.common, "P1D-1", {**spec, "trials": 8}, 10, {}, self.call, resume=True)

    def p1(self, skip, pairs=3, environment=None):
        """Run P1 with a backend that skips a request wherever skip(pair, mode, try) says so."""
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        executable = root / "backend"
        executable.touch(mode=0o700)
        backend, tries = Backend(), {}

        def measured(executable_, operation, context):
            receipt = backend(executable_, operation, context)
            if operation == "trial":
                key = context["pair"], context["mode"]
                tries[key] = tries.get(key, 0) + 1
                receipt["load"].update(offered_rate=context["offered_rate"], latency_ns=[30, 40],
                                       committed_rows=2, cpu_ns=80, wal_bytes=40, cpu_end_ns=80)
                if "seal" in receipt:
                    receipt["seal"]["cpu_with_seal_ns"] = 90
                if skip(*key, tries[key]):
                    receipt["load"] = {"outcome": "censored", "deadline_ns": 1_000_000}
                    receipt.pop("seal", None)
            return receipt

        marked = {**self.common, "rehearsal": True}
        spec = {"trials": 1, "schedule": schedule(pairs), "fresh_clones": True, "reuse_sessions": True,
                "offered_rate": 700, "clients_per_trial": 32}
        with (patch.dict(os.environ, {"TYN_S006_BACKEND": str(executable), **(environment or {})}),
              patch("s006_driver.run_backend", side_effect=measured)):
            stage("driver", root, self.common, "calibration", {"mode": "off"}, 10, {}, self.call)
            done = stage("driver", root, marked, "P1", spec, 10, {}, self.call)
        return done, tries

    def test_a_skipped_request_reruns_the_whole_pair_and_keeps_both(self):
        done, tries = self.p1(lambda pair, mode, attempt: (pair, mode, attempt) == (2, "log", 1))
        self.assertEqual([tries[2, mode] for mode in MODES], [2] * len(MODES))
        self.assertEqual([(record["pair"], record["modes_that_skipped"]) for record in done["rerun"]], [(2, ["log"])])
        self.assertEqual(len(done["rerun"][0]["legs"]), len(MODES))
        self.assertEqual({leg["outcome"] for leg in done["legs"]}, {"verified"})
        self.assertEqual(done["discarded"], [])

    def test_a_mode_that_skips_in_two_attempts_gets_no_more_and_the_others_go_on(self):
        done, tries = self.p1(lambda pair, mode, attempt: mode == "key" and pair > 1)
        self.assertEqual([tries[2, "off"], tries[3, "off"]], [2, 1])
        self.assertEqual([leg["outcome"] for leg in done["legs"] if leg["mode"] == "key"],
                         ["verified", "censored", "censored"])

    def test_a_slow_capture_mode_never_makes_the_first_pair_broken(self):
        for slow in ("summary", "log"):
            done, _ = self.p1(lambda pair, mode, attempt: mode == slow)
            self.assertEqual(done["ruled_out"], [slow])

    def test_two_skipped_attempts_rule_a_mode_out_even_when_its_kept_legs_are_good(self):
        done, _ = self.p1(lambda pair, mode, attempt: (pair, mode, attempt) in
                          ((2, "log", 1), (3, "log", 1), (3, "key", 1)))
        self.assertEqual(done["ruled_out"], ["log"])
        self.assertEqual({leg["outcome"] for leg in done["legs"]}, {"verified"})

    def test_no_more_than_two_reruns_in_a_stage(self):
        done, _ = self.p1(lambda pair, mode, attempt: attempt == 1 and (pair, mode) in
                          ((2, "log"), (3, "key"), (4, "append")), pairs=4)
        self.assertEqual(len(done["rerun"]), 2)
        self.assertEqual([leg["mode"] for leg in done["legs"] if leg["outcome"] == "censored"], ["append"])

    def test_a_broken_first_pair_stops_the_stage_with_its_own_message(self):
        with self.assertRaisesRegex(Stop, "broken first pair: P1, the first pair is broken in off"):
            self.p1(lambda pair, mode, attempt: (pair, mode) == (1, "off"))

    def test_no_leg_starts_after_the_time_limit(self):
        with self.assertRaisesRegex(Stop, "evidence is pending"):
            self.p1(lambda *_: False, environment={"TYN_S006_STOP_AT": "1"})

    def test_a_short_rehearsal_gets_past_the_first_p1_leg(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            executable = root / "backend"
            executable.touch(mode=0o700)
            backend = Backend()

            def short(executable_, operation, context):
                receipt = backend(executable_, operation, context)
                if operation == "trial":
                    receipt["load"].update(offered_rate=context["offered_rate"], latency_ns=[30, 40],
                                           committed_rows=2, cpu_ns=80, wal_bytes=40, cpu_end_ns=80)
                    if "seal" in receipt:
                        receipt["seal"]["cpu_with_seal_ns"] = 90
                return receipt

            spec = {"trials": 1, "schedule": schedule(1), "fresh_clones": True, "reuse_sessions": True,
                    "offered_rate": 700, "clients_per_trial": 32}
            with (patch.dict(os.environ, {"TYN_S006_BACKEND": str(executable)}),
                  patch("s006_driver.run_backend", side_effect=short)):
                stage("driver", root, self.common, "calibration", {"mode": "off"}, 10, {}, self.call)
                marked = {**self.common, "rehearsal": True}
                done = stage("driver", root, marked, "P1", spec, 10, {}, self.call)
                with self.assertRaisesRegex(Stop, "pending|inconclusive|broken first pair"):
                    (root / "judged").mkdir()
                    shutil.copytree(root / "calibration", root / "judged" / "calibration")
                    stage("driver", root / "judged", self.common, "P1", spec, 10, {}, self.call)
            self.assertEqual([leg["committed"] for leg in done["legs"]], [2] * len(MODES))

    def test_coordinator_calls_calibration_paired_seal_and_cleanup(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            executable = root / "backend"
            executable.touch(mode=0o700)
            backend = Backend()
            recorded = {}
            with (patch.dict(os.environ, {"TYN_S006_BACKEND": str(executable)}),
                  patch("s006_driver.run_backend", side_effect=backend)):
                pilot = stage("driver", root, self.common, "calibration", {"mode": "off"}, 10, recorded, self.call)
                observed = stage("driver", root, self.common, "P1D-8", self.seal_spec, 10, recorded, self.call)
                stage("driver", root, self.common, "cleanup", {}, 10, recorded, self.call)
            self.assertEqual(pilot["maximum_commits_per_second"], 1100)
            expected = [(index, mode) for index, order in enumerate(self.seal_spec["schedule"], 1) for mode in order]
            self.assertEqual([(leg["pair"], leg["mode"]) for leg in observed["legs"]], expected)
            self.assertEqual({leg.get("seal_ns") for leg in observed["legs"]}, {400})
            prepared = [req for op, req in backend.requests if op == "trial"]
            self.assertEqual(len({request["attempt"] for request in prepared}), 8)
            self.assertTrue(all(request["trials"] == 8 and request["reuse_sessions"] for request in prepared))
            cleaned = [req.get("attempt") for op, req in backend.requests if op == "cleanup"]
            self.assertEqual(cleaned, [req["attempt"] for req in prepared] + [None])
            self.assertTrue(all(record["status"] == "recorded" for record in recorded.values()))

    def test_each_stage_gets_the_rate_its_connections_can_carry(self):
        expected = {"P1D-1": None, "P1D-8": None, "hot_key": None,
                    "wide_rows": 770, "unrelated_writes": 450}
        for name, rate in expected.items():
            with self.subTest(name), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                executable = root / "backend"
                executable.touch(mode=0o700)
                backend = Backend()
                spec = {**self.seal_spec, "trials": 8 if name == "P1D-8" else 1, "schedule": schedule(2, stage_modes(name))}
                with (patch.dict(os.environ, {"TYN_S006_BACKEND": str(executable)}),
                      patch("s006_driver.run_backend", side_effect=backend)):
                    stage("driver", root, self.common, "calibration", {"mode": "off"}, 10, {}, self.call)
                    stage("driver", root, self.common, name, spec, 10, {}, self.call)
                sent = [req.get("offered_rate") for op, req in backend.requests if op == "trial"]
                self.assertEqual(set(sent), {rate})

    def test_calibration_without_a_needed_sample_is_refused(self):
        for missing in (8, 1):
            with self.subTest(missing), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                executable = root / "backend"
                executable.touch(mode=0o700)
                backend = Backend()
                backend.samples = [row for row in Backend.samples if row["clients"] != missing]
                with (patch.dict(os.environ, {"TYN_S006_BACKEND": str(executable)}),
                      patch("s006_driver.run_backend", side_effect=backend)):
                    with self.assertRaisesRegex(Stop, "evidence is pending"):
                        stage("driver", root, self.common, "calibration", {"mode": "off"}, 10, {}, self.call)

    def test_bad_seal_clock_still_cleans_the_attempt(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            executable = root / "backend"
            executable.touch(mode=0o700)
            backend = Backend(bad_clock=True)
            with (patch.dict(os.environ, {"TYN_S006_BACKEND": str(executable)}),
                  patch("s006_driver.run_backend", side_effect=backend)):
                with self.assertRaisesRegex(Stop, "broken first pair"):
                    stage("driver", root, self.common, "P1D-8", {**self.seal_spec, "offered_rate": 770}, 10, {}, self.call)
                op, context = backend.requests[-1]
                self.assertEqual(op, "cleanup")
                self.assertIn("attempt", context)
                stage("driver", root, self.common, "cleanup", {}, 10, {}, self.call)

    def test_without_backend_measurement_stays_pending(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with patch.dict(os.environ, {"TYN_S006_BACKEND": ""}):
                with self.assertRaisesRegex(Stop, "evidence is pending"):
                    stage("driver", root, self.common, "calibration", {"mode": "off"}, 10, {}, self.call)
                cleaned = stage("driver", root, self.common, "cleanup", {}, 10, {}, self.call)
            self.assertEqual(cleaned["cleanup"], "complete")
            self.assertFalse((root / "driver-state.json").exists())

    def test_unconfirmed_run_cleanup_stays_unfinished(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            executable = root / "backend"
            executable.touch(mode=0o700)
            with (patch.dict(os.environ, {"TYN_S006_BACKEND": str(executable)}),
                  patch("s006_driver.run_backend", side_effect=Backend(cleanup=False))):
                stage("driver", root, self.common, "calibration", {"mode": "off"}, 10, {}, self.call)
                with self.assertRaisesRegex(Stop, "evidence is unfinished"):
                    stage("driver", root, self.common, "cleanup", {}, 10, {}, self.call)

    def test_cleanup_refuses_a_changed_measured_target(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            executable = root / "backend"
            executable.touch(mode=0o700)
            backend = Backend()
            with (patch.dict(os.environ, {"TYN_S006_BACKEND": str(executable)}),
                  patch("s006_driver.run_backend", side_effect=backend)):
                stage("driver", root, self.common, "calibration", {"mode": "off"}, 10, {}, self.call)
                changed = {**self.common, "target": {**self.common["target"], "measured_alias": "other"}}
                with self.assertRaisesRegex(Stop, "evidence is unfinished"):
                    stage("driver", root, changed, "cleanup", {}, 10, {}, self.call)
            self.assertEqual([op for op, _ in backend.requests], ["calibration"])

    def test_p1_derives_latency_and_cpu_from_measured_counts(self):
        load = {"offered_rate": 770, "latency_ns": [30] * 99_000 + [300] * 1000,
                "committed_rows": 200_000, "cpu_ns": 800_000, "wal_bytes": 400_000}
        metrics = p1_metrics({"offered_rate": 770}, load, {"cpu_with_seal_ns": 1_200_000})
        self.assertEqual((metrics["committed"], metrics["median_ns"], metrics["p99_ns"]), (100_000, 30, 30))
        self.assertEqual((metrics["cpu_per_commit"], metrics["total_cpu_per_row"], metrics["wal_bytes_per_row"]),
                         (8, 6, 2))
        with self.assertRaisesRegex(ValueError, "offered rate"):
            p1_metrics({"offered_rate": 700}, load, None)

    def test_seal_requires_durable_report_bytes_and_one_clock(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            context = {**self.common, "mode": "log"}
            (root / "0").mkdir()
            (root / "seal-batch.json").write_text(json.dumps({"clock": "clock", "seal_ns": 10}))
            (root / "0/seal-clock.json").write_text(json.dumps({"clock": "clock", "seal_ns": 12, "fsynced_ns": 20}))
            observed = {**report_evidence(root / "0", context, "b" * 32),
                        "seal_request_ns": 10, "report_fsynced_ns": 20, "seal_clock": "clock", "report_clock": "clock"}
            self.assertEqual(seal_time(observed, root, "clock", 1), 10)
            self.assertEqual(verify_report(observed, root / "0", context), "match")
            (root / "0/report.json").write_text("{}")
            with self.assertRaisesRegex(Pending, "complete captured facts"):
                verify_report({**observed, "report_sha256": sha(root / "0/report.json")}, root / "0", context)
            with self.assertRaisesRegex(ValueError, "durable report evidence"):
                verify_report(observed, root / "0", context)
            with self.assertRaisesRegex(ValueError, "final report fsync"):
                seal_time({**observed, "report_fsynced_ns": 21}, root, "clock", 1)

    def test_empty_captures_and_empty_verification_stay_pending(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            context = {**self.common, "mode": "log"}
            good = report_evidence(root, context, "b" * 32)
            report = json.loads((root / "report.json").read_text())
            for change in ({"frames": [{}]}, {"keys": []}, {"touched": [None]}):
                (root / "report.json").write_text(json.dumps({**report, **change}))
                with self.assertRaisesRegex(Pending, "complete captured facts"):
                    verify_report({**good, "report_sha256": sha(root / "report.json")}, root, context)
            for name, field, empty in (("truth", "observations", [None]), ("transcript", "checks", [None]),
                                       ("transcript", "checks", [{"name": "x", "status": "mismatch"}])):
                observed = report_evidence(root, context, "b" * 32)
                path = root / f"{name}.json"
                path.write_text(json.dumps({**json.loads(path.read_text()), field: empty}))
                truth, transcript, oracle = (root / f"{n}.json" for n in ("truth", "transcript", "oracle"))
                transcript.write_text(json.dumps({**json.loads(transcript.read_text()), "truth_sha256": sha(truth)}))
                oracle.write_text(json.dumps({**json.loads(oracle.read_text()),
                                              "artifacts": {"truth.json": sha(truth), "transcript.json": sha(transcript)}}))
                with self.assertRaisesRegex(Pending, "do not verify"):
                    verify_report({**observed, "oracle_sha256": sha(oracle)}, root, context)

    def test_seal_fixed_bounds_and_concurrency_stay_separate(self):
        rows = self.analysis_rows()
        self.assertEqual(seal_bounds(list(range(1, 101))), [90, 99])
        bounds = measured_bounds(rows)
        self.assertEqual(bounds["methods"]["log"]["seal_p95_ns"], [101, 101])
        self.assertEqual(bounds["methods"]["key"]["mean_off"], [1.0, 1.0])
        self.assertEqual(bounds["eight_branches"]["log"]["median_ns"], 2 * 101)
        wrong = self.analysis_rows()
        wrong["P1D-8"][0] = {**wrong["P1D-8"][0], "key": {"outcome": "wrong"}}
        self.assertEqual(measured_bounds(wrong)["eight_branches"]["key"], {"outcome": "wrong"})
        late = self.analysis_rows()
        late["P1D-8"][0] = {**late["P1D-8"][0], "key": {"outcome": "censored"}}
        figures = measured_bounds(late)["eight_branches"]["key"]
        self.assertEqual((figures["censored"], figures["median_ns"]), (1, 2 * 101 + 2))
        rows["P1D-1"][0]["append"]["outcome"] = "censored"
        partial = measured_bounds(rows)
        self.assertEqual(partial["effects"]["append"], {})
        self.assertEqual(partial["methods"]["log"]["seal_p95_ns"], [101, 101])
        rows["P1"][0]["off"]["outcome"] = "censored"
        with self.assertRaisesRegex(Pending, "verified"):
            measured_bounds(rows)

    @staticmethod
    def analysis_rows():
        p1 = {mode: {"outcome": "verified", "mean_ns": 40, "p99_ns": 50, "median_ns": 30,
                     "cpu_per_commit": 10, "total_cpu_per_row": 15} for mode in MODES}
        legs1 = {mode: {"outcome": "verified", "seal_ns": index + 100} for index, mode in enumerate(MODES) if index}
        legs8 = {mode: {**leg, "seal_ns": 2 * leg["seal_ns"]} for mode, leg in legs1.items()}
        return {"P1": [p1] * 30, "P1D-1": [legs1] * 100, "P1D-8": [legs8] * 20}

    @staticmethod
    def reference_pairs(count):
        order = ["candidate", "baseline"]
        pairs = []
        start = 0
        for pair in range(count):
            legs = []
            for side in (order if pair % 2 == 0 else order[::-1]):
                end = start + (105 if side == "candidate" else 100)
                legs.append({"side": side, "attempt": f"{side}-{pair}", "start_ns": start,
                             "end_ns": end, "status": "match", "value": 1})
                start = end
            pairs.append(legs)
        return pairs

    def test_reference_tail_uses_measured_endpoints(self):
        pairs = self.reference_pairs(100)
        self.assertEqual(reference_ratio(pairs, 100, tail=True), [1.05, 1.05])
        pairs[0][0]["status"] = "censored"
        with self.assertRaisesRegex(ValueError, "censored"):
            reference_ratio(pairs, 100, tail=True)

    def test_analysis_records_without_previous_build_or_batch_references(self):
        common = {**self.common, "fixture_seed": 20260926, "host_facts_sha256": "0" * 64, "measured_versions": {}}
        spec = {"bootstrap_resamples": 10_000, "trial_concurrency": [1, 8]}
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            executable = root / "backend"
            executable.touch(mode=0o700)
            backend = Backend()
            with (patch.dict(os.environ, {"TYN_S006_BACKEND": str(executable)}),
                  patch("s006_driver.run_backend", side_effect=backend),
                  patch("s006_driver.stage_rows", return_value=self.analysis_rows()),
                  patch("s006_driver.bootstrap", side_effect=lambda rows, stat, **_: [stat(rows)] * 2)):
                done = stage("driver", root, common, "analysis", spec, 10, {}, self.call)
            self.assertEqual(backend.requests, [])
            self.assertEqual(sorted(done["bounds"]["methods"]["log"]), ["cpu_off", "mean_off", "p99_off", "seal_p95_ns"])

    def test_analysis_takes_a_stage_of_another_pair_only_when_named(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            inputs = {}
            for name in ("calibration", *WORKLOADS):
                folder = root / name
                folder.mkdir()
                source = {"stage": name, "run_id": "a" * 32, "sha": "s", "host": "H1-8", "schedule": []}
                (folder / "request.json").write_text(json.dumps(source))
                (folder / "receipt.json").write_text(json.dumps(
                    {"request_sha256": sha(folder / "request.json"), "status": "recorded", "cleanup": "complete",
                     "artifacts": {}, "legs": []}))
                inputs[name] = sha(folder / "receipt.json")
            request = {"inputs": inputs, "run_id": "f" * 32, "sha": "s", "host": "H1-8"}
            with self.assertRaisesRegex(ValueError, "another request"):
                stage_rows(request, root)
            with patch("s006_driver.artifacts"):
                stage_rows({**request, "sources": dict.fromkeys(inputs, "a" * 32)}, root)

    def test_every_planned_stage_has_the_schedule_the_driver_expects(self):
        specs = dict(workload_stages(700.0, 100))
        specs["P1-long"] = long_spec(specs["P1"])
        for name, spec in specs.items():
            self.assertEqual(spec["schedule"], schedule(len(spec["schedule"]), stage_modes(name)), name)

    def test_complete_pair_folders_join_to_match_and_no_piece_may_be_missing(self):
        with tempfile.TemporaryDirectory() as tmp:
            made = made_up_pairs(Path(tmp))
            result = made.join()
            self.assertEqual((result["status"], result["provisional_decision"]),
                             ("match", "continue_with_claim"), result)
            # A few pieces only: every join judges the whole run, and "check" has 180 s for all suites.
            self.assertNotEqual(made.join(checks={"prior_gates": "pending"})["status"], "match")
            report = next((made.folders["b"] / "P1D-1").rglob("report.json"))
            for path in (made.root / "a/P1/receipt.json", made.root / "c/BM-04.a/samples.json", report):
                held = path.read_bytes()
                path.unlink()
                self.assertNotEqual(made.join()["status"], "match", path)
                path.write_bytes(held)

    def test_every_stage_reaches_its_pgbench_command_through_the_real_trial_and_load(self):
        """The requests are the ones the real runner and driver make; only the hosts and process starts are fake."""
        seen = {}
        answer = Backend.__call__

        def record(backend, executable, operation, context):
            if operation in ("trial", "calibration"):
                stage = context["stage"]
                seen.setdefault((stage, context.get("mode")), (operation, context))
            return answer(backend, executable, operation, context)

        class Reached(Exception):
            pass

        def started(command, *_):
            raise Reached(command)

        cell = SimpleNamespace(port=50000, identity="a" * 32, clock="boot-1",
                               command_response=lambda *_: {"cpu_ns": 0})
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with patch.object(Backend, "__call__", record):
                made_up_pairs(root)
            operation, context = seen[("P1", "log")]
            seen[("P1-long", "log")] = (operation, {**context, "stage": "P1-long"})  # same request, longer schedule
            self.assertEqual({stage for stage, _ in seen},
                             {"calibration", "P1", "P1-long", "P1D-1", "P1D-8", "wide_rows", "hot_key",
                              "unrelated_writes"})
            alive = SimpleNamespace(poll=lambda: None, terminate=lambda: None, wait=lambda timeout=None: 0)
            fakes = {"remote": lambda _: (None, Path("/pg")), "start_cell": lambda *_: (cell, "dataset"),
                     "ledger": lambda *_, **__: {}, "host_call": lambda *_, **__: {},
                     "tunnel": lambda *_: nullcontext(), "prepare_build": lambda *_: {},
                     "load_bin": lambda _: Path("/pg"), "run_pgbench": started}
            with patch.multiple("s006_backend", **fakes), patch("subprocess.Popen", return_value=alive), \
                    patch.dict(os.environ, {"TYN_S006_UNRELATED_RATE": "1"}):
                for number_, ((stage, mode), (operation, context)) in enumerate(sorted(seen.items(), key=str)):
                    output = root / f"real-{number_}"
                    output.mkdir()
                    with self.assertRaises(Reached, msg=(stage, mode)) as reached:
                        if operation == "calibration":
                            s006_backend.calibration(context, output)
                        else:
                            s006_backend.run_trial(context, output)
                    self.assertEqual(reached.exception.args[0][0], Path("/pg/pgbench"), (stage, mode))

    def test_complete_pair_folders_can_name_the_key_ledger(self):
        with tempfile.TemporaryDirectory() as tmp:
            result = made_up_pairs(Path(tmp), choice="key").join()
            self.assertEqual((result["status"], result["provisional_decision"]),
                             ("match", "switch_to_key_ledger"), result)

    def test_every_stage_starts_through_the_real_driver(self):
        specs = dict(workload_stages(700.0, 100))
        specs["P1-long"] = long_spec(specs["P1"])
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            executable = root / "backend"
            executable.touch(mode=0o700)
            backend = Backend()

            def measured(executable_, operation, context):
                receipt = backend(executable_, operation, context)
                if operation == "trial":
                    receipt["load"].update(offered_rate=context.get("offered_rate"), latency_ns=[30, 40],
                                           committed_rows=2, cpu_ns=80, wal_bytes=40, cpu_end_ns=80)
                    if "seal" in receipt:
                        receipt["seal"]["cpu_with_seal_ns"] = 90
                return receipt

            common = {**self.common, "rehearsal": True}
            with (patch.dict(os.environ, {"TYN_S006_BACKEND": str(executable), "TYN_S006_UNRELATED_RATE": "1"}),
                  patch("s006_driver.run_backend", side_effect=measured)):
                stage("driver", root, self.common, "calibration", {"mode": "off"}, 10, {}, self.call)
                for name, spec in specs.items():
                    spec = {**spec, "schedule": spec["schedule"][:1], "reuse_sessions": True, "fresh_clones": True}
                    done = stage("driver", root, common, name, spec, 10, {}, self.call)
                    self.assertEqual([leg["mode"] for leg in done["legs"]], spec["schedule"][0], name)

    def test_a_look_asks_for_more_pairs_only_while_the_seal_ratio_is_undecided(self):
        for log, rival, undecided, more in ((100, 200, [], None), (100, 100, [], None),
                                            (None, 200, list(RIVALS), 200)):
            done = {pair: [{"mode": mode, "outcome": "verified",
                            "seal_ns": rival if mode != "log" else log or (120 if pair < 5 else 90)}
                           for mode in MODES[1:]] for pair in range(100)}
            look = seal_look(done)
            self.assertEqual((look["undecided"], look["next"]), (undecided, more), (log, rival, look))
        self.assertIsNone(seal_look({1: []}))
        slow = {pair: [{"mode": mode, "outcome": "verified",
                        "seal_ns": 3_000_000_000 if pair < 5 and mode == "key" else 1_000_000_000}
                       for mode in MODES[1:]] for pair in range(100)}
        self.assertIn("key seal p95", seal_look(slow)["undecided"])
        self.assertNotIn("log seal p95", seal_look(slow)["undecided"])

    def test_a_wrong_verdict_in_the_first_long_pair_is_kept_against_its_method(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            executable = root / "backend"
            executable.touch(mode=0o700)
            backend = Backend()

            def measured(executable_, operation, context):
                receipt = backend(executable_, operation, context)
                if operation == "trial":
                    receipt["load"].update(offered_rate=context["offered_rate"], latency_ns=[30, 40],
                                           committed_rows=2, cpu_ns=80, wal_bytes=40, cpu_end_ns=80)
                    if "seal" in receipt:
                        receipt["seal"]["cpu_with_seal_ns"] = 90
                return receipt

            spec = {**long_spec(dict(workload_stages(700.0, 100))["P1"]), "reuse_sessions": True, "fresh_clones": True}
            spec["schedule"] = spec["schedule"][:1]
            with (patch.dict(os.environ, {"TYN_S006_BACKEND": str(executable)}),
                  patch("s006_driver.run_backend", side_effect=measured),
                  patch("s006_driver.verify_report", side_effect=lambda report, output, context:
                        "mismatch" if context["mode"] == "key" else "match")):
                stage("driver", root, self.common, "calibration", {"mode": "off"}, 10, {}, self.call)
                done = stage("driver", root, {**self.common, "rehearsal": True}, "P1-long", spec, 10, {}, self.call)
            self.assertEqual({leg["mode"]: leg["outcome"] for leg in done["legs"]},
                             {"off": "verified", "log": "verified", "key": "wrong"})

    def test_raw_reference_leg_must_match_bound_run(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            build = {"sha": "a" * 40, "binary_sha256": "b" * 64}
            context = {"reference_run_id": "c" * 32, "host": "H1", "host_facts_sha256": "d" * 64,
                       "fixture": {"orders": "synthetic"}, "builds": {"candidate": build}}
            data = root / "raw.log"
            data.write_text("synthetic test observation")
            leg = {"side": "candidate", "attempt": "test", "status": "match",
                   "start_ns": 10, "end_ns": 20, "artifact": "leg.json"}
            recorded = {**leg, "run_id": context["reference_run_id"], "host": "H1",
                        "host_facts_sha256": context["host_facts_sha256"], "fixture": context["fixture"],
                        "build": build, "mode": "log", "metric": "batch_r2", "profile": "P32",
                        "artifacts": {"raw.log": sha(data)}, "endpoint_witness": "raw.log"}
            path = root / "leg.json"

            def bind():
                recorded["artifacts"]["raw.log"] = sha(data)
                path.write_text(json.dumps(recorded))
                context["artifacts"] = {"leg.json": sha(path), "raw.log": sha(data)}

            committed = {"format": "tyn-s006-endpoint/1", "run_id": context["reference_run_id"],
                         "state": "committed", "attempt": "test", "start_ns": 10, "end_ns": 20}
            for witness in ("synthetic test observation", json.dumps({"status": "pending"}),
                            json.dumps({**committed, "state": "pending"})):
                data.write_text(witness)
                bind()
                with self.assertRaisesRegex(Pending, "endpoint witness"):
                    reference_evidence([[leg]], context, root, "log", "batch_r2", "candidate", "P32")
            data.write_text(json.dumps(committed))
            bind()
            reference_evidence([[leg]], context, root, "log", "batch_r2", "candidate", "P32")
            with self.assertRaisesRegex(Pending, "does not identify"):
                reference_evidence([[{**leg, "end_ns": 21}]], context, root, "log", "batch_r2", "candidate", "P32")
