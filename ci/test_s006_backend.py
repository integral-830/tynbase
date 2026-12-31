"""Pure tests for the production S006 adapter. No SSH or database is started."""

import io
import json
import subprocess
import tempfile
import unittest
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import s006_backend
from accept_s006 import sha
from s006_driver import TRIAL_LIMIT_S, VERIFIER_WAIT_LIMIT_S, WORKLOAD_LIMIT_S
from s006_backend import (verifier_profile, DATABASE, Pending, attempt_after, verify_on_host, workload_policy, cleanup, ledger_command, measured_cell,
                          pgbench_command, pgbench_samples, references, reserve, run_trial, owned_resources)


class MeasuredBackend(unittest.TestCase):
    def test_report_is_handed_to_the_verifier_and_absence_stays_pending(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            live = {"system_identifier": 7, "database": DATABASE, "data_directory": "/d", "server_start_us": 9}
            (root / "report.json").write_text("{}")
            (root / "measurement.json").write_text(json.dumps({"identity": live}))
            handoff = root / "handoff"
            handoff.mkdir()
            request = {"port": 49800, "pg_bin": "/pg", "handoff_dir": str(handoff), "wait": 0,
                       "scripts": {"work.sql": "SELECT 1;"}, "trial": {"profile": "hot_key"},
                       "binding": {"attempt": "a" * 32, "mode": "log", "report_sha256": sha(root / "report.json")}}
            statements = []
            with patch("s006_backend.measured_cell", return_value=(root, "tyn/workers/x")), \
                    patch("s006_backend.controller_sql", side_effect=lambda *a: statements.append(a[-1])):
                self.assertEqual(verify_on_host(request)["status"], "pending")
                inbox = handoff / ("a" * 32)
                asked = json.loads((inbox / "request.json").read_text())
                self.assertEqual((asked["profile"], asked["connection"]["user"]), ("hot_key", "tyn_verifier"))
                self.assertEqual(asked["connection"]["live_identity"], live)
                self.assertEqual(asked["scripts"], [{"path": str(inbox / "work.sql"), "sha256": sha(inbox / "work.sql")}])
                self.assertIn("GRANT pg_read_all_data, pg_read_all_settings", statements[0])
                self.assertFalse((inbox / "oracle.json").exists())
                other = {**request, "wait": 5, "binding": {**request["binding"], "attempt": "c" * 32}}
                with patch("s006_backend.time.sleep",
                           side_effect=lambda _: (handoff / ("c" * 32) / "oracle.json").write_text("{}")):
                    self.assertEqual(verify_on_host(other), {"status": "answered", "folder": str(handoff / ("c" * 32))})
                with self.assertRaisesRegex(ValueError, "between 0 and 900"):
                    verify_on_host({**request, "wait": 901})

    def test_one_trial_call_outlasts_the_workload_and_the_verifier_wait(self):
        self.assertGreater(TRIAL_LIMIT_S, WORKLOAD_LIMIT_S + VERIFIER_WAIT_LIMIT_S)
        session = (Path(__file__).resolve().parents[1] / "crates/tyn-cli/src/cell_session.rs").read_text()
        self.assertIn(f"const SESSION_LIMIT_S: u64 = {TRIAL_LIMIT_S};", session)

    def test_each_workload_declares_the_keys_its_script_writes(self):
        def keys(stage, **extra):
            return workload_policy({"stage": stage, **extra})["public.orders"]["allowed_ids"]

        self.assertEqual(keys("P1"), [[1, 9], [11, 101]])
        self.assertEqual(keys("hot_key"), [[1, 1]])
        self.assertEqual(keys("P1D-1", touched_keys=100), [[1, 9], [11, 101]])
        self.assertEqual(sum(last - first + 1 for first, last in keys("wide_rows")), 1_000_000)
        self.assertIn("public.s006_unrelated", workload_policy({"stage": "unrelated_writes"}))

    def test_pgbench_reads_only_the_steady_state_and_counts_missing_transactions(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "transactions.1"
            path.write_text("0 0 600 0 10 0 200\n"
                            "0 1 900 0 11 0 200\n"
                            "0 2 skipped 0 11 10 50000\n"
                            "0 4 50 0 12 0 10\n")
            self.assertEqual(pgbench_samples([path], 11_000_000_000, 12_000_000_000, True), ([50_000], 1))
            path.write_text("0 3 failed 0 11 20 100\n")
            with self.assertRaisesRegex(ValueError, "transaction failed"):
                pgbench_samples([path], 11_000_000_000, 12_000_000_000, True)
            with self.assertRaisesRegex(ValueError, "no measured"):
                pgbench_samples([], 11_000_000_000, 12_000_000_000, True)
            command = pgbench_command(Path("/pg"), Path(tmp), 5432, Path("/work.sql"), Path(tmp),
                                      8, 700, ["-T", "360"], 20260926)
            self.assertEqual(command[-3:], ["--rate=700", "--latency-limit=1000", DATABASE])
            self.assertEqual(command[command.index("-T") + 1], "360")

    def test_writes_that_are_not_timed_get_no_rate(self):
        for stage, paced in (("P1D-1", False), ("P1D-8", False), ("hot_key", False), ("wide_rows", True)):
            with self.subTest(stage), tempfile.TemporaryDirectory() as tmp:
                request = {"stage": stage, "touched_keys": 2, "offered_rate": 700}
                with (patch("s006_backend.load_bin", return_value=Path("/pg")),
                      patch("s006_backend.load_seed", return_value=1),
                      patch("s006_backend.run_pgbench", side_effect=lambda command, *_: command)):
                    command = s006_backend.load(SimpleNamespace(port=1), request, 0, Path(tmp), Path(tmp), 1)
                self.assertEqual("--rate=700.0" in command, paced)

    def test_a_timed_p1_leg_is_not_sealed_and_a_losing_case_seal_ends_as_lost(self):
        def trial(stage, mode, command=None, stamped=None,
                  diagnostics=b"tynbase: evidence read incomplete: over the reader's limit\n"):
            def answer(name, _expected, timeout=None):
                if name == "seal":
                    self.assertIsNotNone(command, f"{stage} {mode} was sealed")
                    raise command
                return {"cpu_ns": 2000}

            process = SimpleNamespace(communicate=lambda timeout: (b"", diagnostics))
            cell = SimpleNamespace(identity="a" * 32, clock="boot", port=50123, command_response=answer,
                                   process=process, clean=lambda: cleaned.append(stage))
            context = {"run_id": "b" * 32, "attempt": "a" * 32, "mode": mode, "trials": 1, "stage": stage,
                       "touched_keys": 2, "offered_rate": 700, "build": {"seeds": {}}}
            with (tempfile.TemporaryDirectory() as tmp,
                  patch("s006_backend.remote", return_value=(object(), Path("/pg"))),
                  patch("s006_backend.start_cell", return_value=(cell, "tyn/workers/x")),
                  patch("s006_backend.tunnel", side_effect=lambda *_: nullcontext()),
                  patch("s006_backend.ledger", return_value=stamped or {}),
                  patch("s006_backend.host_call", return_value={"clock": "boot", "seal_ns": 10}),
                  patch("s006_backend.load", return_value={"latency_ns": [20] if stage == "wide_rows" else [20, 20], "skipped": 0, "cpu_ns": 700,
                                                           "wal_bytes": 600, "cpu_end_ns": 1500})):
                return run_trial(context, Path(tmp))

        cleaned = []
        self.assertNotIn("seal", trial("P1", "log"))
        for stage, mode, command, stamped, reason in (
                ("wide_rows", "log", RuntimeError("measurement cell exited early"), None, "over the reader's limit"),
                ("wide_rows", "log", s006_backend.DeadlineExpired(), None, "within 900 s"),
                ("wide_rows", "key", None, {"status": "over_time", "clock": "boot"}, "within 900 s")):
            seal = trial(stage, mode, command, stamped)["seal"]
            self.assertEqual(seal["outcome"], "lost")
            self.assertIn(reason, seal["reason"])
        # Stopped: P1, the log cell that gave no answer (asked anyway), the key ledger and its scratch. Not the exited one.
        self.assertEqual(cleaned, ["P1", "wide_rows", "wide_rows", "wide_rows"])
        with self.assertRaises(TimeoutError):
            trial("wide_rows", "log", TimeoutError("transport"))
        limit = {"status": "read_limit", "clock": "boot"}
        with patch("s006_backend.read_report") as copy:
            refused = trial("wide_rows", "key", stamped=limit)
            copy.assert_called_once()
            self.assertTrue(copy.call_args.kwargs["refused"])
        with patch("s006_backend.read_report", side_effect=OSError("copy failed")), self.assertRaises(OSError):
            trial("wide_rows", "key", stamped=limit)
        with self.assertRaisesRegex(ValueError, "clock"):
            trial("wide_rows", "key", stamped={**limit, "clock": "changed"})
        with self.assertRaisesRegex(ValueError, "clock"):
            trial("wide_rows", "key", stamped={"status": "over_time", "clock": "changed"})
        self.assertEqual(refused["seal"], {"outcome": "lost", "reason": "ledger result exceeded the read limit"})
        with self.assertRaisesRegex(ValueError, "transaction count"):
            trial("hot_key", "log")
        slow = b"tynbase: evidence read incomplete\n"
        with self.assertRaisesRegex(RuntimeError, "exited"):
            trial("wide_rows", "log", RuntimeError("exited"), diagnostics=slow)
        for stage, outcome in (("wide_rows", "unchecked"), ("P1D-1", None)):
            no_answer = patch("s006_backend.verify_report_on_host", side_effect=s006_backend.NoAnswer("no answer"))
            sealed = {"clock": "boot", "seal_ns": 100, "fsynced_ns": 200, "helper_cpu_ns": 1}
            with no_answer, patch("s006_backend.read_report", return_value={}):
                if outcome is None:
                    with self.assertRaises(s006_backend.NoAnswer):
                        trial(stage, "key", stamped=sealed)
                else:
                    self.assertEqual(trial(stage, "key", stamped=sealed)["seal"]["outcome"], outcome)
        with self.assertRaisesRegex(RuntimeError, "exited early"):  # outside a losing case it is a fault
            trial("P1D-1", "log", RuntimeError("measurement cell exited early"))

    def test_calibration_measures_the_client_counts_of_the_paced_stages(self):
        counts = []

        def trial(context, directory):
            counts.append(context["clients_per_trial"])
            # The real load step, on the request the coordinator writes: its "pair" is the host pair's letter.
            with (patch("s006_backend.run_pgbench", return_value={}),
                  patch("s006_backend.load_bin", return_value=Path("/pg"))):
                s006_backend.load(SimpleNamespace(port=1), context, 0, directory, directory, 1)
            return {"load": {"outcome": "verified", "latency_ns": [1]}}

        with (tempfile.TemporaryDirectory() as tmp,
              patch("s006_backend.prepare_build", return_value={}),
              patch("s006_backend.run_trial", side_effect=trial),
              patch("s006_backend.cleanup", return_value={"absence_confirmed": True})):
            result = s006_backend.calibration({"run_id": "b" * 32, "stage": "calibration", "host_pair": "a"}, Path(tmp))
        self.assertEqual(counts, [8, 1])
        self.assertEqual([row["clients"] for row in result["samples"]], [8, 1])

    def test_the_load_tunnel_starts_a_session_so_the_server_does_not_hold_replies(self):
        started = []

        def popen(command, **options):
            started.append((command, options))
            return SimpleNamespace(stdin=SimpleNamespace(close=lambda: None), poll=lambda: 0)

        cell = SimpleNamespace(port=1, socket=Path("/remote"),
                               host=SimpleNamespace(settings=SimpleNamespace(measured="measured")))
        with (tempfile.TemporaryDirectory() as tmp,
              patch.object(Path, "is_socket", return_value=True),
              patch("s006_backend.subprocess.Popen", side_effect=popen)):
            with s006_backend.tunnel(cell, Path(tmp)):
                pass
        command, options = started[0]
        self.assertNotIn("-N", command)
        self.assertEqual(command[-3:], ["--", "measured", "cat"])
        self.assertEqual(options["stdin"], s006_backend.subprocess.PIPE)

    def test_trial_uses_fresh_mode_specific_cells_and_seals_all_capture_trials(self):
        leg = "a" * 32
        for mode in ("off", "log", "key", "append", "summary"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                calls = []

                def start(_stack, _context, _host, _pg_bin, mode, attempt, _directory, label):
                    calls.append(("start", mode, label, attempt))
                    def command(name, _expected, timeout=None):
                        if name == "seal":
                            calls.append(("seal", attempt))
                            return {"clock": "boot", "seal_ns": 30, "fsynced_ns": 130}
                        return {"cpu_ns": 2000}
                    return SimpleNamespace(identity=attempt, clock="boot", port=50123, command_response=command,
                                           clean=lambda: calls.append(("clean", attempt))), f"tyn/workers/{attempt}"

                def ledger(cell, _pg_bin, mode, action, **extra):
                    calls.append((action, mode, cell.identity, extra))
                    return {"clock": "boot", "seal_ns": 100, "fsynced_ns": 200, "helper_cpu_ns": 50}

                context = {"run_id": "b" * 32, "attempt": leg, "mode": mode, "trials": 8,
                           "stage": "P1D-8", "touched_keys": 2, "offered_rate": 700}
                with (patch("s006_backend.remote", return_value=(object(), Path("/pg"))),
                      patch("s006_backend.start_cell", side_effect=start),
                      patch("s006_backend.tunnel", side_effect=lambda *_: nullcontext()),
                      patch("s006_backend.ledger", side_effect=ledger),
                      patch("s006_backend.host_call", side_effect=lambda _, op, req: (
                          {"clock": "boot", "seal_ns": 10} if op == "_clock" else
                          {"next_xid": "700", "tables": {}} if op == "_start_state" else
                          {"clock": "boot", "seal_ns": 100, "fsynced_ns": 200, "helper_cpu_ns": 50})),
                      patch("s006_backend.load", return_value={"latency_ns": [20, 20], "skipped": 0,
                                                             "cpu_ns": 700, "wal_bytes": 600,
                                                             "cpu_end_ns": 1500}),
                      patch("s006_backend.read_report", side_effect=lambda cell, *_: {"attempt": cell.identity}),
                      patch("s006_backend.verify_report_on_host",
                            side_effect=lambda cell, *_: calls.append(("verify", cell.identity)) or
                            {"attempt": cell.identity})):
                    result = run_trial(context, root)
                self.assertEqual(result["prepared"]["clones"],
                                 [f"tyn/workers/{attempt_after(leg, i)}" for i in range(8)])
                count = 16 if mode == "key" else 8
                self.assertEqual(sum(call[0] == "clean" for call in calls), count)
                if mode == "off":
                    self.assertNotIn("seal", result)
                else:
                    self.assertEqual((len(result["seal"]["reports"]), result["seal"]["report_fsynced_ns"]), (8, 200))
                if mode == "key":
                    self.assertEqual(sum(call[0] == "fence" for call in calls), 8)
                if mode != "off":
                    # Every clone is verified after the last seal and before the first teardown.
                    kinds = [call[0] for call in calls if call[0] in ("seal", "verify", "clean")]
                    self.assertEqual(kinds, sorted(kinds, key=("seal", "verify", "clean").index))
                    self.assertEqual(kinds.count("verify"), 8)
                    self.assertEqual(len(result["seal"]["verify_seconds"]), 8)

    def test_unrelated_failure_takes_priority_over_workload_timeout(self):
        request = {"stage": "unrelated_writes", "target": {"pg_bin": "/bin"}, "offered_rate": 10}
        for status, error in ((1, ValueError), (0, s006_backend.DeadlineExpired)):
            with (tempfile.TemporaryDirectory() as tmp, patch("s006_backend.subprocess.Popen") as side,
                  patch.dict("os.environ", TYN_S006_UNRELATED_RATE="10"),
                  patch("s006_backend.run_pgbench", side_effect=s006_backend.DeadlineExpired())):
                side.return_value.poll.return_value = status
                with self.assertRaises(error):
                    s006_backend.load(SimpleNamespace(port=1), request, 0, Path(tmp), Path(tmp), 1)

    def test_a_stats_timeout_is_not_a_workload_deadline(self):
        cell = SimpleNamespace(watch=io.BytesIO(), pending=b"", process=SimpleNamespace(stdout=None))
        with patch("s006_backend.select.select", return_value=([], [], [])):
            for name, error in (("stats", TimeoutError), ("seal", s006_backend.DeadlineExpired)):
                with self.assertRaises(error) as caught:
                    s006_backend.Measurement.command_response(cell, name, name)
                self.assertIs(type(caught.exception), error)

    def test_a_losing_case_past_its_limit_is_censored_and_any_other_stage_fails(self):
        cell = SimpleNamespace(identity="a" * 32, clock="boot", port=50123, clean=lambda: None,
                               command_response=lambda *_: {"cpu_ns": 1})
        for stage, raises in (("wide_rows", False), ("P1", True)):
            with tempfile.TemporaryDirectory() as tmp:
                context = {"attempt": "a" * 32, "mode": "off", "trials": 1, "stage": stage, "run_id": "b" * 32}
                with (patch("s006_backend.remote", return_value=(object(), Path("/pg"))),
                      patch("s006_backend.start_cell", return_value=(cell, "tyn/workers/x")),
                      patch("s006_backend.tunnel", side_effect=lambda *_: nullcontext()),
                      patch("s006_backend.host_call", return_value={}),
                      patch("s006_backend.load", side_effect=s006_backend.DeadlineExpired())):
                    if raises:
                        with self.assertRaises(s006_backend.DeadlineExpired):
                            run_trial(context, Path(tmp))
                    else:
                        self.assertEqual(run_trial(context, Path(tmp))["load"],
                                         {"outcome": "censored", "deadline_ns": 900 * 10**9})

    def test_the_long_check_reaches_the_verifier_as_p1(self):
        self.assertEqual([verifier_profile(stage) for stage in ("P1-long", "P1", "P1D-1", "wide_rows")],
                         ["P1", "P1", "P1D-1", "wide_rows"])

    def test_host_error_keeps_reader_exit_without_remote_output(self):
        host = SimpleNamespace(command=lambda *args: args)
        failed = SimpleNamespace(returncode=4, stderr="private row\ntrigger reader did not publish complete evidence (exit -9)")
        with patch("s006_backend.subprocess.run", return_value=failed), self.assertRaises(ValueError) as caught:
            s006_backend.host_call(host, "_ledger", {})
        self.assertIn("exit -9", str(caught.exception))
        self.assertNotIn("private row", str(caught.exception))

    def test_explicit_reader_limit_is_distinct_from_other_incomplete_reports(self):
        reason = "ledger result exceeded the read limit"
        with tempfile.TemporaryDirectory() as tmp:
            report = Path(tmp) / "report.json"
            refused = {"format": "tyn-rival-facts/1", "mode": "key", "capture_status": "incomplete",
                       "verdict": None, "reason": reason}
            for change in ({}, {"mode": "append"}, {"reason": "could not read complete evidence"},
                           {"capture_status": "complete"}, {"verdict": "match"}):
                report.write_text(json.dumps({**refused, **change}))
                self.assertEqual(s006_backend.reader_limit(report, "key"), not change)

    def test_reader_refusal_keeps_bound_bytes_and_rejects_a_changed_copy(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cell = SimpleNamespace(identity="a" * 32, socket=root / "socket",
                                   host=SimpleNamespace(command=lambda *args: args))
            context = {"mode": "key", "run_id": "b" * 32}
            report = root / "report.json"
            report.write_text(json.dumps({"format": "tyn-rival-facts/1", "mode": "key",
                                          "capture_status": "incomplete", "verdict": None,
                                          "reason": "ledger result exceeded the read limit"}))
            s006_backend.bind_report(root, cell.identity, "key")
            saved = root / "saved"
            saved.mkdir()
            s006_backend.read_report(cell, saved, context, refused=True)
            for name in ("report.json", "report-binding.json"):
                self.assertEqual((saved / name).read_bytes(), (root / name).read_bytes())
            report.write_text("{}")
            other = root / "other"
            other.mkdir()
            with self.assertRaisesRegex(ValueError, "not the one"):
                s006_backend.read_report(cell, other, context, refused=True)

    def test_reader_limit_requires_unchanged_pool_after_seal(self):
        request = {"attempt": "a" * 32, "port": 49800, "mode": "append", "pg_bin": "/pg", "action": "open"}
        for guid in (81, 82):
            with (self.subTest(guid=guid), tempfile.TemporaryDirectory() as tmp,
                  patch("s006_backend.measured_cell", return_value=(Path(tmp), "tyn/workers/a")),
                  patch("s006_backend.host_binding", side_effect=[("boot", 81), ("boot", 81), ("boot", guid)]),
                  patch("s006_backend.controller_sql", side_effect=["append", "180", "", "append", "180", "", "t", ""]),
                  patch("s006_backend.subprocess.run", return_value=SimpleNamespace(returncode=3))):
                (Path(tmp) / "report.json").write_text(json.dumps({
                    "format": "tyn-rival-facts/1", "mode": "append", "capture_status": "incomplete",
                    "verdict": None, "reason": "ledger result exceeded the read limit"}))
                ledger_command(request)
                seal = {**request, "action": "seal", "seal_seconds": 900}
                if guid == 81:
                    self.assertEqual(ledger_command(seal), {"status": "read_limit", "clock": "boot"})
                else:
                    with self.assertRaisesRegex(ValueError, "pool changed"):
                        ledger_command(seal)

    def test_ledger_seal_fences_writers_before_committing_marker(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            commands = []

            def controller(_socket, _port, _pg_bin, query):
                commands.append(query)
                if query.startswith("SELECT mode"):
                    return "append"
                if query.startswith("SELECT extract"):
                    return "180.00"
                if query.startswith("SELECT NOT"):
                    return "t"
                return ""

            request = {"attempt": "a" * 32, "port": 49800, "mode": "append", "pg_bin": "/pg", "action": "open"}
            reader = SimpleNamespace(returncode=0, stdout=json.dumps({"report_fsynced_monotonic_ns": 200}))
            (root / "report.json").write_text("{}")
            with (patch("s006_backend.measured_cell", return_value=(root, "tyn/workers/" + "a" * 32)),
                  patch("s006_backend.host_binding", return_value=("host-boot", 81)),
                  patch("s006_backend.controller_sql", side_effect=controller),
                  patch("s006_backend.time.monotonic_ns", return_value=100),
                  patch("s006_backend.subprocess.run", return_value=reader) as run):
                self.assertEqual(ledger_command(request)["status"], "open")
                observed = ledger_command({**request, "action": "seal"})
            first = next(i for i, query in enumerate(commands) if "'OPEN'" in query)
            last = next(i for i, query in enumerate(commands) if "'SEAL'" in query)
            revoked = commands.index("ALTER ROLE tyn_agent NOLOGIN")
            self.assertLess(first, revoked)
            self.assertLess(revoked, last)
            self.assertEqual((observed["seal_ns"], observed["fsynced_ns"]), (100, 200))
            self.assertIn("bench/rivals/r2_append_ledger/read.py", run.call_args.args[0])
            published = json.loads((root / "report-binding.json").read_text())
            self.assertEqual((published["attempt"], published["mode"]), ("a" * 32, "append"))

    def test_cleanup_only_probes_the_registered_resources_for_the_leg(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "P1" / "attempt"
            root.mkdir(parents=True)
            request = {"run_id": "a" * 32, "attempt": "b" * 32, "artifact_dir": str(root)}
            reserve(request, "1" * 32)
            reserve({**request, "attempt": "c" * 32}, "2" * 32)
            host = SimpleNamespace(command=lambda *args: args)
            remaining = [{"attempt": "1" * 32, "kind": "scope",
                          "resource": owned_resources("1" * 32)["scope"], "state": "present"}]
            with (patch("s006_backend.remote", return_value=(host, Path("/pg"))),
                  patch("s006_backend.host_call", return_value=remaining) as run):
                self.assertEqual(cleanup(request), {"absence_confirmed": False, "remaining": remaining})
            self.assertEqual(run.call_args.args[-1], ["1" * 32])
            self.assertEqual(json.loads((root / "recovery.json").read_text())["remaining"], remaining)

    def test_ledger_controller_requires_the_recorded_mode_and_port(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            attempt = "a" * 32
            dataset = f"tyn/workers/{attempt}"
            (root / "measurement.json").write_text(json.dumps(
                {"attempt": attempt, "dataset": dataset, "mode": "append", "port": 49800}))
            with (patch("s006_backend.attempt_path", return_value=root),
                  patch("s006_backend.recorded_dataset", return_value=dataset)):
                self.assertEqual(measured_cell(attempt, 49800, "append"), (root, dataset))
                for port, mode in ((49801, "append"), (49800, "key")):
                    with self.assertRaisesRegex(ValueError, "recorded measured cell"):
                        measured_cell(attempt, port, mode)

    def test_reference_builds_must_match_the_operator_pin(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "reference.json"
            observed = {"builds": {"previous": {"sha": "a" * 40, "binary_sha256": "d" * 64},
                                   "release": {"sha": "b" * 40, "binary_sha256": "e" * 64}}}
            path.write_text(json.dumps(observed))
            path.with_name("SHA256SUMS").write_text(f"{sha(path)}  {path.name}\n")
            env = {"TYN_S006_REFERENCES": str(path), "TYN_S006_PREVIOUS_SHA": "c" * 40,
                   "TYN_S006_PREVIOUS_BINARY_SHA256": "d" * 64, "TYN_S006_RELEASE_SHA": "b" * 40,
                   "TYN_S006_RELEASE_BINARY_SHA256": "e" * 64}
            with patch.dict("os.environ", env):
                with self.assertRaisesRegex(Pending, "designated accepted builds"):
                    references({}, Path(tmp))
            with patch.dict("os.environ", {**env, "TYN_S006_PREVIOUS_SHA": "a" * 40}):
                with self.assertRaisesRegex(Pending, "raw reference run evidence"):
                    references({}, Path(tmp))
