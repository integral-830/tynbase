"""Exercise the S006 evidence protocol with fake commands and no PostgreSQL."""

import json
import io
import platform
import subprocess
import tempfile
from contextlib import redirect_stderr, redirect_stdout
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from accept import EXIT, Stop
from accept_s003 import Remote
from accept_s006 import (branch_starts, start_gate, correctness_host, REHEARSAL_MARK, PG_VERSION_COMMAND, judged_checks, apply_checks, latency_held, measured_host, CHECKS, FORMAT, MODES, RIVALS, ROOT, decide, effect, left_out, main,
                         measure, pair_run, gather, PAIRS, schedule, selection, seal, sha, verdicts, workload_stages)


def facts_text(kernel="7.0.0-1021-aws", zfs="2.4.0-1", mark="tyn-reduced: smaller than H1"):
    return (f"{mark}\n$ uname -srm\nLinux {kernel} x86_64\n$ cat /sys/module/zfs/version\n{zfs}\n"
            f"$ {PG_VERSION_COMMAND}\npostgres (PostgreSQL) 18.7 (Ubuntu)\n")


def analysis():
    def fixed(number):
        return [number, number]

    method = {key: fixed(1) for key in ("p99_off", "p99_previous", "mean_off", "mean_previous",
                                      "cpu_off", "cpu_previous", "seal_previous", "batch_r2",
                                      "batch_previous", "batch_release")}
    method["seal_p95_ns"] = fixed(1_000_000_000)
    return {"methods": dict.fromkeys(("log", "key"), method),
            "effects": {name: {"ledger_increase": fixed(0.05), "median_contrast_ns": fixed(0),
                               "cpu_contrast_ns_per_row": fixed(0), "seal_ratio": fixed(0.7)}
                        for name in RIVALS}}


class Driver:
    def __init__(self, vary=None):
        self.requests = []
        self.vary = vary

    def __call__(self, _driver, request, receipt, _timeout, directory):
        sent = json.loads(request.read_text())
        name = sent["stage"]
        self.requests.append(sent)
        result = {"format": FORMAT, "request_sha256": sha(request), "status": "recorded",
                  "cleanup": "complete"}
        if name != "cleanup":
            raw = directory / "raw.json"
            raw.write_text("{}\n")
            result["artifacts"] = {raw.name: sha(raw)}
        if name == "calibration":
            result["maximum_commits_per_second"] = 1000
        if "schedule" in sent:
            result["legs"] = [
                {"pair": pair, "mode": mode, "attempt": f"{name}-{pair}-{mode}", "outcome": "verified",
                 "committed": 100000, "median_ns": 30, "total_cpu_per_row": 15}
                for pair, order in enumerate(sent["schedule"], 1) for mode in order
            ]
            if name in ("P1D-1", "P1D-8"):
                for leg in result["legs"]:
                    if leg["mode"] != "off":
                        leg["seal_ns"] = 1_000_000_000
        if name == "analysis":
            result["bounds"] = analysis()
        code = self.vary(sent, result, directory) if self.vary else None
        receipt.write_text(json.dumps(result))
        return 0 if code is None else code


class Runner(unittest.TestCase):
    def measure(self, driver):
        with tempfile.TemporaryDirectory() as tmp, patch("accept_s006.LOAD_PAIRS", 2):
            report = {}
            result = measure("test-only", Path(tmp), {"sha": "a" * 40}, dict.fromkeys(MODES[1:], True),
                             2, 3, report, run=driver)
            return result, report

    def test_measured_host_is_asked_through_this_runner(self):
        remote = Remote(SimpleNamespace(measured="m", remote_root="/r"))
        with patch("accept_s006.checked", return_value='{"boot": "b"}') as sent:
            self.assertEqual(measured_host(remote, "/pg"), {"boot": "b"})
        self.assertIn("ci/accept_s006.py _host /pg H1", sent.call_args.args[-1])

    def test_latency_hold_is_read_from_the_kernel_value(self):
        for output, code, held in ((" 00 00 00 00\n", 0, True), (" 00 94 35 77\n", 0, False), ("", 1, False)):
            with patch("accept_s006.subprocess.run", return_value=SimpleNamespace(returncode=code, stdout=output)):
                self.assertEqual(latency_held(), held)

    def test_schedule_is_balanced_and_repeatable(self):
        planned = schedule(4)
        self.assertEqual(planned, schedule(4))
        for before, after in zip(planned[::2], planned[1::2], strict=True):
            self.assertEqual(set(before), set(MODES))
            self.assertEqual(before, after[::-1])

    def test_p1_runs_32_clients_at_the_rate_it_is_given(self):
        # The rate stays 70 % of the 8-client calibration (test_s006_driver), so the load does not change.
        p1 = dict(workload_stages(700.0, 100))["P1"]
        self.assertEqual((p1["clients_per_trial"], p1["offered_rate"]), (32, 700.0))

    def setUp(self):
        starts = patch("accept_s006.branch_starts")
        self.starts = starts.start()
        self.addCleanup(starts.stop)

    def pair_options(self, pair, **changes):
        return SimpleNamespace(**{"pair": pair, "resume": None, "p1_pairs": 30, "sample_pairs": None,
                                  "p1_seconds": 120, "p1_warmup": 30, "seal_pairs": 100, **changes})

    def test_each_pair_runs_its_own_stages_and_never_judges(self):
        for pair, stages in PAIRS.items():
            driver = Driver()
            with tempfile.TemporaryDirectory() as tmp:
                result = pair_run("test-only", Path(tmp), {"sha": "a" * 40}, self.pair_options(pair), 3, {}, run=driver)
            self.assertEqual((result["status"], result["provisional_decision"]), ("inconclusive", None))
            self.assertEqual([request["stage"] for request in driver.requests], ["calibration", *stages, "cleanup"])

    def test_sample_pairs_limits_both_seal_stages_and_special_cases(self):
        for pair in ("b", "c"):
            driver = Driver()
            with tempfile.TemporaryDirectory() as tmp:
                pair_run("test-only", Path(tmp), {"sha": "a" * 40}, self.pair_options(pair, sample_pairs=1),
                         3, {}, run=driver)
            self.assertEqual({s["stage"]: len(s["schedule"]) for s in driver.requests if "schedule" in s},
                             dict.fromkeys(PAIRS[pair], 1))

    def test_a_larger_look_extends_the_recorded_pairs_and_nothing_else_may_change(self):
        with tempfile.TemporaryDirectory() as tmp:
            common, driver = {"sha": "a" * 40}, Driver()
            pair_run("test-only", Path(tmp), common, self.pair_options("b"), 3, {}, run=driver)
            resumed = self.pair_options("b", resume="x", seal_pairs=200)
            pair_run("test-only", Path(tmp), common, resumed, 3, {}, run=driver)
            sent = [request for request in driver.requests if request["stage"] == "P1D-1"]
            self.assertEqual([len(request["schedule"]) for request in sent], [100, 200])
            self.assertEqual(sent[1]["schedule"][:100], sent[0]["schedule"])
            self.assertTrue((Path(tmp) / "P1D-1/request-1.json").is_file())
            result = pair_run("test-only", Path(tmp), common, self.pair_options("b", resume="x"), 3, {}, run=driver)
            self.assertIn("other settings", result["reason"])

    def three_pairs(self, root, **changes):
        folders = []
        for number_, pair in enumerate(PAIRS, 1):
            folder = root / pair
            folder.mkdir()
            common = {"step": "S006", "run_id": str(number_) * 32, "sha": "a" * 40, "host": "H1-8",
                      "fixture_seed": 1, "measured_versions": {}, "driver_sha256": "d", "host_pair": pair,
                      "host_facts_sha256": pair * 64, **changes.get(pair, {})}
            (folder / "host-facts.txt").write_text("tyn-reduced\n")
            common["host_facts_sha256"] = sha(folder / "host-facts.txt")
            (folder / "common.json").write_text(json.dumps(common))
            ended = pair_run("test-only", folder, common, self.pair_options(pair), 3, {}, run=Driver())
            (folder / "run.json").write_text(json.dumps(ended))
            seal(folder)
            folders.append(folder)
        return folders

    def test_join_judges_three_pair_folders_as_one_run(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            folders = self.three_pairs(root)
            joined = root / "joined"
            joined.mkdir()
            by_pair, sources = gather(folders, joined)
            self.assertEqual((sources["P1"], sources["P1D-1"], sources["wide_rows"]), ("1" * 32, "2" * 32, "3" * 32))
            driver, report = Driver(), {}
            common = {"sha": "a" * 40, "host": "H1-8", "host_facts_sha256": "b" * 64, "run_id": "f" * 32,
                      "fixture_seed": 1, "measured_versions": {}, "driver_sha256": "d", "step": "S006"}
            result = measure("test-only", joined, common, dict.fromkeys(MODES[1:], True), 100, 3, report,
                             run=driver, sources=sources)
            self.assertEqual([request["stage"] for request in driver.requests], ["analysis"], result)
            self.assertEqual(driver.requests[0]["sources"], sources)
            self.assertEqual(result["provisional_decision"], "continue_with_claim", result)

    def test_join_refuses_a_difference_or_a_missing_pair(self):
        for changes, message in (({"c": {"sha": "b" * 40}}, "differ in sha"),
                                 ({"b": {"rehearsal": True}}, "differ in rehearsal"),
                                 ({"c": {"host_pair": "a"}}, "pair a, pair b and pair c")):
            with tempfile.TemporaryDirectory() as tmp:
                folders = self.three_pairs(Path(tmp), **changes) if "host_pair" not in changes.get("c", {}) else None
                if folders is None:
                    folders = self.three_pairs(Path(tmp))
                    (folders[2] / "common.json").write_text((folders[0] / "common.json").read_text())
                joined = Path(tmp) / "joined"
                joined.mkdir()
                with self.assertRaisesRegex(Stop, message):
                    gather(folders, joined)

    def test_a_losing_case_over_900_seconds_is_lost_and_the_run_goes_on(self):
        for mode, deadline, incomplete in (("append", 900 * 10**9, False), ("off", 900 * 10**9, False),
                                           ("summary", 10**6, False), ("log", 10**6, False),
                                           ("off", 10**6, True)):
            def vary(sent, result, _directory):
                if sent["stage"] == "wide_rows":
                    for leg in result["legs"]:
                        if leg["mode"] == mode:
                            leg.update(outcome="censored", deadline_ns=deadline)

            observed, _ = self.measure(Driver(vary))
            if incomplete:
                self.assertIn("losing-case evidence is incomplete", observed["reason"])
            else:
                self.assertEqual(observed["censored_and_lost"], {"wide_rows": {
                    mode: "lost, over 900 s" if deadline >= 900 * 10**9 else "lost, could not hold the rate"}})

    def test_a_mode_that_could_not_hold_the_rate_is_never_chosen(self):
        for ruled, decision in ((["log"], "switch_to_key_ledger"), (["log", "key"], "stop"), (["off"], None)):
            def vary(sent, result, _directory):
                if sent["stage"] == "P1":
                    result["ruled_out"] = ruled

            observed, _ = self.measure(Driver(vary))
            self.assertEqual(observed["provisional_decision"], decision, observed)
            if decision:
                self.assertEqual(observed["reasons"]["log"], {"P1": "could not hold the offered rate"})

    def test_only_a_rehearsal_may_have_a_short_p1_leg(self):
        def short(sent, result, _directory):
            if sent["stage"] == "P1":
                result["legs"][0]["committed"] = 99_999

        options = self.pair_options("a", p1_pairs=1)
        with tempfile.TemporaryDirectory() as tmp:
            result = pair_run("test-only", Path(tmp), {"sha": "a" * 40}, options, 3, {}, run=Driver(short))
        self.assertIn("100000 commits", result["reason"])

    def test_a_pair_resumes_its_own_run_from_the_command_line(self):
        head, real, printed = "a" * 40, pair_run, io.StringIO()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            facts, driver = root / "facts.txt", root / "driver"
            facts.write_text("tyn-reduced\n")
            driver.touch(mode=0o700)
            arguments = ["--host", "H1-8", "--host-facts", str(facts), "--measured", "m", "--remote-root", "/repo",
                         "--driver", str(driver), "--pair", "a"]
            pins = {"python": {"version": platform.python_version()}}
            fake = Driver()
            with (patch("accept_s006.ROOT", root), patch("accept_s006.clean_head", return_value=head),
                  patch("accept_s006.platform.system", return_value="Linux"),
                  patch("accept_s006.tomllib.loads", return_value=pins),
                  patch("accept_s006.Path.read_text", autospec=True, side_effect=lambda path, *a, **k:
                        "" if path.name == "versions.toml" else
                        "11111111-1111-1111-1111-111111111111" if path.name == "boot_id" else
                        path.read_bytes().decode()),
                  patch("accept_s006.latency_held", return_value=True),
                  patch("accept_s006.measured_host", return_value={"boot": "2" * 32, "sha": head, "versions": {},
                                                                  "latency_held": True}),
                  patch("accept_s006.pair_run", side_effect=lambda *a: real(*a, run=fake)),
                  redirect_stdout(printed), redirect_stderr(io.StringIO())):
                for flag, value in (("--sample-pairs", "0"), ("--p1-seconds", "121"), ("--p1-warmup", "31")):
                    with self.assertRaises(SystemExit):
                        main([*arguments, flag, value])
                self.assertEqual(main(arguments), EXIT["inconclusive"])
                folder = Path(json.loads(printed.getvalue())["results"])
                ran = len(fake.requests)
                self.assertEqual(main([*arguments, "--resume", folder.name]), EXIT["inconclusive"])
                self.assertEqual([sent["stage"] for sent in fake.requests[ran:]], ["cleanup", "cleanup"],
                                 "recorded stages are not run again")
                summary = json.loads((folder / "run.json").read_text())
                self.assertEqual((summary["host_pair"], summary["provisional_decision"]), ("a", None))
                self.assertNotIn("rehearsal", summary)
                printed.seek(0)
                printed.truncate()
                main([*arguments, "--p1-seconds", "30"])
                shortened = Path(json.loads(printed.getvalue())["results"])
                self.assertTrue(json.loads((shortened / "run.json").read_text())["rehearsal"])
                self.assertTrue((folder / "run-1.json").is_file())
                facts.write_text("tyn-reduced\nanother host\n")
                self.assertEqual(main([*arguments, "--resume", folder.name]), EXIT["usage"])
                with self.assertRaises(SystemExit):
                    main([*arguments[:-1], "--p1-pairs", "3"])

    def test_measurements_cover_all_modes_and_keep_the_attempt_identity(self):
        driver = Driver()
        result, report = self.measure(driver)
        self.assertEqual((result["status"], result["provisional_decision"]), ("match", "continue_with_claim"))
        self.assertEqual(
            [r["stage"] for r in driver.requests],
            ["calibration", "P1", "P1-seal", "P1D-1", "P1D-8", "wide_rows", "hot_key", "unrelated_writes",
             "analysis", "cleanup"],
        )
        self.assertEqual(driver.requests[1]["offered_rate"], 700)
        self.assertEqual(driver.requests[1]["warmup_seconds"], 30)
        self.assertEqual([r["trials"] for r in driver.requests[3:5]], [1, 8])
        for request in driver.requests[3:5]:
            self.assertEqual(request["seal_start"], "seal_request")
            self.assertEqual(request["seal_end"], "durable_report_fsynced")
            self.assertEqual(request["seal_form"], "local")
            self.assertEqual(request["oracle_verification"], "outside_timer")
        self.assertEqual(set(driver.requests[-2]["inputs"]), set(report) - {"analysis", "cleanup"})

    def test_a_lost_or_unchecked_losing_case_is_reported_and_the_run_goes_on(self):
        def vary(sent, result, _directory):
            if sent["stage"] == "wide_rows":
                for leg in result["legs"]:
                    if leg["mode"] == "log":
                        leg.update(outcome="lost", reason="over the reader's limit")
                    elif leg["mode"] == "key":
                        leg.update(outcome="unchecked", reason="sealed, report not checked", seal_ns=5)

        result, _ = self.measure(Driver(vary))
        self.assertEqual(result["status"], "match", result)
        self.assertEqual(result["censored_and_lost"]["wide_rows"], {"log": "lost, over the reader's limit"})
        self.assertEqual(result["sealed_not_checked"]["wide_rows"]["key"]["seal_ns"], 5)

    def test_missing_or_censored_seal_cannot_pass_for_the_selected_method(self):
        for stage, mode, censored, decision, status in (
                ("P1D-1", "key", True, "switch_to_key_ledger", "inconclusive"),
                ("P1D-1", "log", False, "switch_to_key_ledger", "match"),
                ("P1D-1", "key", False, "switch_to_key_ledger", "inconclusive"),
                ("P1D-1", "summary", False, "continue_without_claim", "match")):
            with self.subTest(stage=stage, mode=mode, censored=censored):
                def vary(sent, result, _directory):
                    if sent["stage"] == stage:
                        leg = next(leg for leg in result["legs"] if leg["mode"] == mode)
                        leg.pop("seal_ns")
                        if censored:
                            leg.update(outcome="censored", deadline_ns=10_000_000_000)

                result, _ = self.measure(Driver(vary))
                self.assertEqual((result["provisional_decision"], result["status"]), (decision, status))
                for gate in ("seal_p95_ns",):
                    self.assertEqual(result["selected_gates"][gate], status)

    def test_eight_branches_are_only_reported_but_not_optional(self):
        for outcome, status in (("wrong", "mismatch"), ("censored", "match")):
            def vary(sent, result, _directory):
                if sent["stage"] == "P1D-8":
                    result["legs"][0].update(outcome=outcome, deadline_ns=1)

            observed, _ = self.measure(Driver(vary))
            self.assertEqual(observed["status"], status, observed)
            self.assertEqual(observed["provisional_decision"] is None, outcome == "wrong")
        driver = Driver()
        observed, _ = self.measure(driver)
        self.assertEqual(observed["eight_branches"]["state"], "reported, not judged")
        sent = {request["stage"]: request for request in driver.requests}
        self.assertEqual((len(sent["P1D-8"]["schedule"]), len(sent["P1D-1"]["schedule"])), (20, 2))
        self.assertNotIn("off", {mode for order in sent["P1D-1"]["schedule"] + sent["P1D-8"]["schedule"]
                                 for mode in order})

    def test_skips_in_a_losing_case_cost_that_case_only(self):
        def vary(sent, result, _directory):
            if sent["stage"] == "unrelated_writes":
                result["ruled_out"] = ["log", "key"]

        observed, _ = self.measure(Driver(vary))
        self.assertEqual(observed["eligible"], {"log": True, "key": True}, observed)
        self.assertEqual(observed["censored_and_lost"]["unrelated_writes"],
                         dict.fromkeys(("log", "key"), "lost, could not hold the rate"))

    def test_a_pair_that_did_not_end_as_recorded_is_not_joined(self):
        with tempfile.TemporaryDirectory() as tmp:
            folders = self.three_pairs(Path(tmp))
            (folders[1] / "run.json").write_text('{"status": "mismatch", "reason": "a host changed"}')
            joined = Path(tmp) / "joined"
            joined.mkdir()
            with self.assertRaisesRegex(Stop, "pair b did not end as recorded: a host changed"):
                gather(folders, joined)

    def test_join_rejects_changed_inputs_even_if_the_stage_looks_complete(self):
        with tempfile.TemporaryDirectory() as tmp:
            folders = self.three_pairs(Path(tmp))
            facts = folders[0] / "host-facts.txt"
            facts.write_text("swapped")
            for reseal in (False, True):
                if reseal:
                    seal(folders[0])
                with self.assertRaisesRegex(Stop, "evidence changed"):
                    gather(folders, Path(tmp) / "joined")

    def test_join_rechecks_oracle_after_measurement(self):
        from accept_s006 import joined
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            driver, oracle = root / "driver", root / "oracle"
            driver.write_text("driver")
            oracle.write_text("original")
            folders = self.three_pairs(root, **{pair: {"driver_sha256": sha(driver)} for pair in PAIRS})
            options = SimpleNamespace(driver=driver, oracle_evidence=[oracle], join=folders,
                                      host_facts=folders[0] / "host-facts.txt", host="H1-8")

            def change(*args, **kwargs):
                oracle.write_text("changed")
                return {"status": "match"}

            with (patch("accept_s006.ROOT", root), patch("accept_s006.clean_head", return_value="a" * 40),
                  patch("accept_s006.correctness_host", return_value={}),
                  patch("accept_s006.judged_checks", return_value=({}, [])),
                  patch("accept_s006.measure", side_effect=change), patch("accept_s006.start_gate"),
                  redirect_stdout(io.StringIO())):
                self.assertEqual(joined(options), EXIT["mismatch"])

    def test_interrupted_pair_cannot_erase_a_completed_wrong_leg(self):
        def interrupt(sent, result, directory):
            if sent["stage"] == "P1D-8":
                result["discarded"] = ["partial", "finished"]
                leg = directory / "finished/leg.json"
                leg.parent.mkdir()
                leg.write_text('{"outcome":"wrong"}')
                result["artifacts"]["finished/leg.json"] = sha(leg)
        observed, _ = self.measure(Driver(interrupt))
        self.assertEqual(observed["status"], "mismatch")

    def test_a_retry_cannot_erase_a_wrong_verdict(self):
        def retry(sent, result, directory):
            if sent["stage"] == "P1-seal":
                result["rerun"] = [{"pair": 1, "modes_that_skipped": ["append"],
                                    "legs": [{"mode": "log", "outcome": "wrong"}]}]
        observed, _ = self.measure(Driver(retry))
        self.assertEqual(observed["status"], "mismatch")

    def test_a_match_requires_starts_and_both_oracles_without_common_failures(self):
        log = ("log", [], [], [])
        key = ("key", [], [], [])
        for checks, starts, expected in (([log], "match", "inconclusive"),
                                         ([log, key], "inconclusive", "inconclusive"),
                                         ([log, ("key", ["undo"], ["prior_gates"], [])], "match", "match"),
                                         ([log, ("key", [], ["ledger_protections"], [])], "match", "mismatch")):
            result = {"status": "match", "provisional_decision": "continue_with_claim"}
            apply_checks(result, checks, {}, starts)
            self.assertEqual(result["status"], expected)

    def test_a_method_is_correct_only_if_every_oracle_file_says_so(self):
        found = iter([({"log": True, "key": True}, [], []), ({"log": False, "key": None}, [], [])])
        with tempfile.TemporaryDirectory() as tmp, patch("accept_s006.verdicts", side_effect=lambda *_: next(found)), \
                patch("accept_s006.left_out", return_value=[]):
            path = Path(tmp) / "oracle.json"
            path.write_text("{}")
            correct, _ = judged_checks([path, path], "a", "b")
        self.assertEqual(correct, {"log": False, "key": None})
        result = {"status": "match", "provisional_decision": "continue_with_claim"}
        apply_checks(result, [("log", [], [], []), ("key", [], [], [])], correct, "match")
        self.assertEqual((result["status"], result["provisional_decision"], result["wrong_k_verdicts"]),
                         ("match", "continue_with_claim", ["log"]))

    def test_a_cheaper_ledger_is_checked_at_300_seconds_before_any_switch(self):
        for long_log, lose_long, state in ((40, False, "held"), (30, False, "turned round"),
                                           (40, True, "missing or broken")):
            def vary(sent, result, _directory):
                if sent["stage"] in ("P1", "P1-long"):
                    dearer = 40 if sent["stage"] == "P1" else long_log
                    for leg in result["legs"]:
                        if leg["mode"] == "log":
                            leg["median_ns"] = dearer
                    if sent["stage"] == "P1-long" and lose_long:
                        result["status"] = "pending"
                if sent["stage"] == "P1D-1":  # the log has no seal figure: the key ledger would be chosen
                    result["legs"][0]["seal_ns"] = 1
                if sent["stage"] == "P1":
                    result["ruled_out"] = []

            def bounds(sent, result, directory):
                vary(sent, result, directory)
                if sent["stage"] == "analysis":
                    result["bounds"]["effects"]["key"]["seal_ratio"] = [0.7, 0.7]
                    result["bounds"]["effects"]["key"]["ledger_increase"] = [0.0, 0.0]

            driver = Driver(bounds)
            observed, _ = self.measure(driver)
            sent = {request["stage"]: request for request in driver.requests}
            self.assertEqual((sent["P1-long"]["duration_seconds"], len(sent["P1-long"]["schedule"])), (300, 5))
            self.assertNotIn("P1-long", sent["analysis"]["inputs"])
            check = observed["cheaper_ledger_check"]
            self.assertEqual((check["rows"], check["state"]), (["median commit time"], state))
            self.assertIn("without the seal", check["note"])
            self.assertEqual(observed["provisional_decision"],
                             "switch_to_key_ledger" if state == "held" else "continue_without_claim", observed)

    def test_a_wrong_leg_of_the_long_check_rules_its_method_out(self):
        def vary(sent, result, _directory):
            if sent["stage"] in ("P1", "P1-long"):
                for leg in result["legs"]:
                    if leg["mode"] == "log":
                        leg["median_ns"] = 40
            if sent["stage"] == "P1-long":
                next(leg for leg in result["legs"] if leg["mode"] == "log")["outcome"] = "wrong"

        observed, _ = self.measure(Driver(vary))
        self.assertFalse(observed["eligible"]["log"], observed)

    def test_branch_starts_are_judged_on_the_absolute_limit_and_never_end_the_pair(self):
        patch.stopall()
        options = SimpleNamespace(measured="m", remote_root="/r", pg_bin="/pg", host="H1-8", seed="s006-log")
        for slow, status in ((0, "match"), (10, "inconclusive"), (200, "mismatch")):
            times = iter([2_000_000_000] * slow + [1_000_000_000] * (200 - slow))
            with tempfile.TemporaryDirectory() as tmp, patch("accept_s006.Remote.helper"), \
                    patch("accept_s006.run_once", side_effect=lambda *_: ({"client_ready_ns": next(times)}, [])):
                branch_starts(options, Path(tmp), {"sha": "a" * 40})
                self.assertEqual(start_gate(Path(tmp), "a" * 40), status)
                self.assertEqual(start_gate(Path(tmp), "b" * 40), "inconclusive")
                (Path(tmp) / "BM-04.a/samples.json").write_text(json.dumps({"client_ready_ns": [1] * 200}))
                self.assertEqual(start_gate(Path(tmp), "a" * 40), "inconclusive")
        with tempfile.TemporaryDirectory() as tmp, patch("accept_s006.Remote.helper", side_effect=RuntimeError("x")):
            branch_starts(options, Path(tmp), {"sha": "a" * 40})
            self.assertEqual(start_gate(Path(tmp), "a" * 40), "inconclusive")
            self.assertTrue((Path(tmp) / "BM-04.a/not-measured.json").is_file())

    def test_correctness_may_come_from_a_rehearsal_host_with_the_same_versions(self):
        with tempfile.TemporaryDirectory() as tmp:
            pair, other = Path(tmp) / "pair.txt", Path(tmp) / "other.txt"
            pair.write_text(facts_text())
            other.write_text(f"{REHEARSAL_MARK}\n" + facts_text())
            self.assertEqual(correctness_host(other, [pair])["use"], "correctness only, no timing")
            for text, message in ((facts_text(zfs="9.9.9-1"), "differs in zfs"),
                                  (facts_text(kernel="6.0.0-other"), "differs in kernel"),
                                  (facts_text().replace("$ uname -srm", "$ uname"), "no kernel version line")):
                other.write_text(text)
                with self.assertRaisesRegex(Stop, message):
                    correctness_host(other, [pair])

    def test_a_match_needs_commit_p99_of_the_chosen_method_inside_the_limit(self):
        correct = dict.fromkeys(MODES[1:], True)
        for interval, status in (([1.0, 1.04], "match"), ([1.04, 1.06], "inconclusive"),
                                 ([1.06, 1.07], "inconclusive"), (None, "inconclusive")):
            evidence = analysis()
            for method in ("log", "key"):
                evidence["methods"][method] = {**evidence["methods"][method], "p99_off": interval or [1, 1]}
            if interval is None:
                for method in ("log", "key"):
                    del evidence["methods"][method]["p99_off"]
                    evidence["methods"][method]["p99_off"] = [1, 1]
            result = decide(evidence, correct, {"log", "key"} if interval is None else set(), set(), 400)
            self.assertNotEqual(result["status"] == "match", status != "match", (interval, result))

    def test_pending_stage_does_not_become_a_pass(self):
        def vary(sent, result, _directory):
            if sent["stage"] == "P1":
                result["status"] = "pending"
        driver = Driver(vary)
        observed, report = self.measure(driver)
        self.assertEqual((observed["status"], report["P1"]["status"]), ("inconclusive", "pending"))
        self.assertIsNone(observed["provisional_decision"])
        self.assertEqual([r["stage"] for r in driver.requests], ["calibration", "P1", "cleanup"])

    def test_missing_leg_and_digest_mismatch_keep_evidence_unfinished(self):
        def vary(sent, result, directory):
            if sent["stage"] == "P1":
                result["legs"].pop()
            if sent["stage"] == "cleanup":
                # The cleanup action still runs when the measurement has already failed.
                self.assertTrue(directory.is_dir())
        result, report = self.measure(Driver(vary))
        self.assertEqual((result["status"], report["cleanup"]["status"]), ("unfinished", "recorded"))
        self.assertEqual(report["P1"]["status"], "unfinished")
        self.assertNotIn("P1D-1", report)

        def change_raw(sent, _result, directory):
            if sent["stage"] == "calibration":
                (directory / "raw.json").write_text("changed")
        result, report = self.measure(Driver(change_raw))
        self.assertEqual((result["status"], report["cleanup"]["status"]), ("unfinished", "recorded"))
        self.assertNotIn("P1", report)

    def test_losing_case_with_censored_leg_cannot_pass(self):
        def vary(sent, result, _directory):
            if sent["stage"] == "wide_rows":
                next(leg for leg in result["legs"] if leg["mode"] == "off").update(outcome="censored",
                                                                                 deadline_ns=1000000000)
        observed, report = self.measure(Driver(vary))
        self.assertEqual(observed["status"], "inconclusive")
        self.assertIsNone(observed["provisional_decision"])
        self.assertEqual(report["cleanup"]["status"], "recorded")

    def test_failed_cleanup_withholds_the_decision(self):
        def vary(sent, result, _directory):
            if sent["stage"] == "cleanup":
                result["cleanup"] = "unconfirmed"
        result, report = self.measure(Driver(vary))
        self.assertEqual(result["status"], "unfinished")
        self.assertIsNone(result["provisional_decision"])
        self.assertEqual(report["cleanup"]["status"], "unfinished")

    def test_driver_timeout_still_requests_cleanup(self):
        def vary(sent, _result, _directory):
            if sent["stage"] == "calibration":
                raise subprocess.TimeoutExpired("driver", 3)
        driver = Driver(vary)
        result, _ = self.measure(driver)
        self.assertEqual(result["status"], "unfinished")
        self.assertEqual([r["stage"] for r in driver.requests], ["calibration", "cleanup"])

    def test_invalid_speed_has_no_effect_and_weak_denominator_can_use_seal(self):
        self.assertEqual(effect({}, False, True), "missed")
        self.assertEqual(effect({"ledger_increase": [-0.02, 0], "seal_ratio": [0.4, 0.5]}, True, True), "met")
        evidence = {"ledger_increase": [0, 0.02], "seal_ratio": [0.45, 0.55]}
        self.assertEqual(effect(evidence, True, False), "pending")
        self.assertEqual(effect(evidence, True, True), "missed")

    def test_all_provisional_selection_rules(self):
        all_met = dict.fromkeys(RIVALS, "met")
        self.assertEqual(selection(True, True, all_met), "continue_with_claim")
        self.assertEqual(selection(True, True, {**all_met, "key": "missed"}), "switch_to_key_ledger")
        self.assertEqual(selection(False, True, all_met), "switch_to_key_ledger")
        self.assertEqual(selection(True, False, {**all_met, "key": "missed"}), "continue_without_claim")
        self.assertEqual(selection(True, True, {**all_met, "summary": "missed"}), "continue_without_claim")
        self.assertEqual(selection(False, False, all_met), "stop")
        self.assertIsNone(selection(True, True, {**all_met, "key": "pending"}))

    def test_unresolved_eligibility_and_absolute_gate_do_not_pass(self):
        evidence = analysis()
        correct = dict.fromkeys(MODES[1:], True)
        self.assertEqual(decide(evidence, {**correct, "log": None}, set(), set(), 400)["status"], "inconclusive")
        result = decide(evidence, correct, set(), set(), 400)
        self.assertEqual(sorted(result["selected_gates"]), ["commit_p99", "seal_p95_ns"])
        self.assertTrue(result["not_judged"]["batch_r2"]["state"].startswith("moved to S018"))
        self.assertTrue(result["not_judged"]["mean_previous"]["state"].startswith("not applicable"))

    def test_the_report_says_why_a_row_keeps_a_method_out(self):
        evidence = analysis()
        evidence["methods"] = {"log": {**evidence["methods"]["log"], "mean_off": [1.04, 1.06]},
                               "key": {**evidence["methods"]["key"], "cpu_off": [1.06, 1.07], "p99_off": [1.06, 1.07]}}
        result = decide(evidence, dict.fromkeys(MODES[1:], True), set(), set(), 400)
        self.assertEqual(result["reasons"], {"log": {"mean_off": "not shown to be within the limit"},
                                             "key": {"cpu_off": "over the limit", "p99_off": "over the limit"}})
        self.assertEqual(result["provisional_decision"], "stop")

    def test_small_host_miss_of_the_fixed_limit_is_inconclusive(self):
        evidence = analysis()
        evidence["methods"]["log"]["seal_p95_ns"] = [3_000_000_000, 3_100_000_000]
        correct = dict.fromkeys(MODES[1:], True)
        self.assertEqual(decide(evidence, correct, set(), set(), 400)["status"], "mismatch")
        self.assertEqual(decide(evidence, correct, set(), set(), 400, "H1-8")["status"],
                         decide(evidence, correct, set(), set(), 400, "H1-S")["status"])
        result = decide(evidence, correct, set(), set(), 400, "H1-S")
        self.assertEqual(result["selected_gates"]["seal_p95_ns"], "inconclusive")
        self.assertEqual(result["status"], "inconclusive")

    def test_host_facts_must_match_the_claimed_host(self):
        with tempfile.TemporaryDirectory() as tmp:
            facts = Path(tmp) / "host.txt"
            for host, text in (("H1-S", "full host\n"), ("H1", "tyn-reduced\n")):
                facts.write_text(text)
                with redirect_stderr(io.StringIO()):
                    self.assertEqual(main(["--host", host, "--host-facts", str(facts)]), EXIT["usage"])

    def test_missing_driver_is_recorded_as_inconclusive_without_host_calls(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            facts = root / "host.txt"
            facts.write_text("H1 host facts\n")
            with (patch("accept_s006.ROOT", root), patch("accept_s006.clean_head", return_value="a" * 40),
                  patch("accept_s006.signal.signal"), patch("accept_s006.Remote") as ssh,
                  redirect_stdout(io.StringIO())):
                self.assertEqual(main(["--host", "H1", "--host-facts", str(facts)]), 3)
            ssh.assert_not_called()
            report, = (root / "bench/results/S006").glob("*/run.json")
            self.assertEqual(json.loads(report.read_text())["status"], "inconclusive")

    def test_load_host_losing_the_latency_hold_during_the_run_cannot_match(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            (root / "versions.toml").write_text('[python]\nversion = "3"\n')
            facts, driver, oracle = root / "host.txt", root / "driver", root / "oracle.json"
            facts.write_text("full host\n")
            driver.write_text("x")
            driver.chmod(0o755)
            oracle.write_text('{"choice":"log"}')
            host = {"sha": "a" * 40, "boot": "0" * 32, "latency_held": True, "versions": {}}
            with (patch("accept_s006.ROOT", root), patch("accept_s006.clean_head", return_value="a" * 40),
                  patch("accept_s006.signal.signal"), patch("accept_s006.Remote"),
                  patch("accept_s006.platform.system", return_value="Linux"),
                  patch("accept_s006.platform.python_version", return_value="3"),
                  patch("accept_s006.Path.read_text", autospec=True,
                        side_effect=lambda p, *a, **k: "1" * 32 if str(p).startswith("/proc") else
                        p.read_bytes().decode()),
                  patch("accept_s006.latency_held", side_effect=[True, False]),
                  patch("accept_s006.measured_host", return_value=host),
                  patch("accept_s006.verdicts", return_value=({}, [], [])),
                  patch("accept_s006.measure", return_value={"status": "match"}),
                  redirect_stdout(io.StringIO())):
                code = main(["--host", "H1", "--host-facts", str(facts), "--measured", "m", "--remote-root", "/r",
                             "--driver", str(driver), "--oracle-evidence", str(oracle)])
            self.assertEqual(code, EXIT["mismatch"])

    def test_ancillary_oracle_observations_do_not_turn_into_passes(self):
        case_root = ROOT / "tests/cases/S006/expected.json"
        cases = json.loads(case_root.read_text())["required_k_cases"]
        expected = {name: json.loads((ROOT / "fixtures/kcases" / f"{name.lower()}.json").read_text())
                    ["runs"][0]["verdict"] for name in cases}
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "oracle.json"
            raw = path.with_name("raw.json")
            raw.write_text("{}")
            methods = {mode: {"k_verdicts": dict(expected), "negative_verdicts":
                              {"N17": "UNKNOWN", "N21": "FAIL", "N22": "FAIL", "N23": "FAIL"}}
                       for mode in MODES[1:]}
            checks = dict.fromkeys(CHECKS, "match")
            checks.update(undo="not_run", ledger_protections="mismatch", R6="recorded")
            path.write_text(json.dumps({"sha": "a" * 40, "host_facts_sha256": "b" * 64,
                                        "artifacts": {raw.name: sha(raw)}, "checks": checks, "methods": methods}))
            correct, pending, failed = verdicts(path, "a" * 40, "b" * 64)
            self.assertTrue(all(correct.values()))
            self.assertEqual((pending, failed), (["undo"], ["ledger_protections"]))
            # "not run" closes G09 and R6 only, is listed, and is never a match.
            checks.update(G09="not run", R6="not run", R4="not run")
            path.write_text(json.dumps({"sha": "a" * 40, "host_facts_sha256": "b" * 64,
                                        "artifacts": {raw.name: sha(raw)}, "checks": checks, "methods": methods}))
            self.assertEqual(verdicts(path, "a" * 40, "b" * 64)[1], ["R4", "undo"])
            self.assertEqual(left_out(path), ["G09", "R6"])
