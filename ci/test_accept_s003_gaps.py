"""Fake-command checks for S002 undo, S003 diagnostic cleanup, and branch grades."""

import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from accept_s002 import MOUNT, cleanup
import accept_s003
from accept_s003 import (REFUSALS, STARTS, helper_recovery, oracle_cleanup_complete, record_host_case, small_template,
                         supervise_helper, supervised_response)
from accept_s003_cases import branch_fixture_agreement, load
from accept_s003_drills import destroy_drill, inactive, run_drill, run_refusal
from accept_s004 import CASES, verified_rows
from test_accept_s004 import synthetic


class RunnerGaps(unittest.TestCase):
    def test_a_correctness_receipt_names_the_measured_host_as_s004_does(self):
        remote = SimpleNamespace(command=lambda python, *rest: [sys.executable, *rest])
        memory = os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE")
        self.assertEqual(accept_s003.correctness_host(remote), f"correctness-only-{os.cpu_count()}vcpu-{memory // 2**30}GiB")

    def test_a_seed_receipt_stays_equal_when_the_parent_of_the_clones_grows(self):
        manifest = {"seed_id": "s", "dataset": "tyn/seeds/s", "snapshot": "tyn/seeds/s@seed", "manifest_digest": "d",
                    "system_identifier": 1, "start_position": "0/1", "pg_version": "18.7"}
        with tempfile.TemporaryDirectory() as folder:
            (Path(folder) / "s.json").write_text(json.dumps(manifest))
            receipts = []
            for size, sync in (("24576", "disabled"), ("30720", "disabled"), ("30720", "standard")):
                live = lambda name: {"sync": sync if name == "tyn/workers" else "standard", "referenced": size
                                     if name == "tyn/workers" else "9"}
                with (patch.object(accept_s003, "ROOT", Path(folder)), patch.object(accept_s003, "verify_seed_manifest"),
                      patch.object(accept_s003, "dataset_properties", live)):
                    receipts.append(accept_s003.seed_receipt("s.json"))
        self.assertEqual(receipts[0], receipts[1])
        self.assertNotEqual(receipts[1], receipts[2])
        self.assertEqual(receipts[0]["properties"]["referenced"], "9")

    def test_a_refusal_counts_only_when_the_expected_startup_check_made_it(self):
        attempt = "a" * 32
        refused = f"attempt {attempt} dataset tyn/workers/{attempt} (x)\nready: seed_mismatch: the worker failed seed or role verification; diagnostics in /tmp/x"
        said = {kind: f"{reason or ''}\nERROR:  seed_mismatch\n" for kind, reason in REFUSALS.items()}

        def grade(kind, log, code=4, stdout="", listed=""):
            with tempfile.TemporaryDirectory() as tmp:
                (Path(tmp) / "socket").mkdir()
                (Path(tmp) / "postgresql.seed-check.stderr").write_text(log)
                with (patch("accept_s003_drills.subprocess.run",
                            return_value=subprocess.CompletedProcess([], code, stdout, refused)),
                      patch("accept_s003_drills.attempt_path", return_value=Path(tmp)),
                      patch("accept_s003_drills.recorded_dataset", return_value=f"tyn/workers/{attempt}"),
                      patch("accept_s003_drills.zfs", return_value=listed)):
                    return run_refusal("tynbase", "dev", "db", "/pg", "noop.sql", kind, {"recovery": {}})["status"]

        for kind in REFUSALS:
            with self.subTest(kind=kind):
                self.assertEqual(grade(kind, said[kind]), "match")
                self.assertEqual(grade(kind, "ERROR:  connection refused\n"), "unfinished")
                self.assertEqual(grade(kind, said[kind], code=0), "mismatch")
                self.assertEqual(grade(kind, said[kind], stdout='{"event":"ready"}'), "mismatch")
                self.assertEqual(grade(kind, said[kind], listed=f"tyn/workers/{attempt}"), "mismatch")
        self.assertEqual(grade("wrong-role", said["wrong-identifier"]), "unfinished")

    def test_postgres_mode_leaves_correctness_pending_and_reports_a_failed_rerun(self):
        cases = dict.fromkeys(accept_s003.PENDING_CASES, "match")
        for rerun, status, checks in (("match", "inconclusive", "match"), ("mismatch", "mismatch", "mismatch"),
                                      ("unfinished", "unfinished", "pending")):
            with (self.subTest(rerun=rerun), tempfile.TemporaryDirectory() as tmp,
                  patch("accept_s003.ROOT", Path(tmp)), patch("accept_s003.clean_head", return_value="f" * 40),
                  patch("accept_s003.tomllib.loads", return_value={"postgresql": {"version": "18"}, "python": {"version": "3"}}),
                  patch("accept_s003.platform.python_version", return_value="3"),
                  patch("accept_s003.checked", return_value="postgres (PostgreSQL) 18"),
                  patch("accept_s003.stock_oracle", return_value={"status": "match", "cases": cases}),
                  patch("accept_s003.undo_rerun", return_value={"status": rerun, "cases": {"all": rerun}}), patch("builtins.print")):
                (Path(tmp) / "versions.toml").write_text("")
                accept_s003.main(["S003", "--postgres"])
                result = json.loads(next(Path(tmp).glob("tests/results/S003/*/cases.json")).read_text())
                self.assertEqual((result["status"], result["postgres_checks"], result["timing"]),
                                 (status, checks, "not measured"))
                self.assertEqual(result["correctness"], "mismatch" if rerun == "mismatch" else "pending")

    def test_small_template_needs_every_sample_and_durable_writes(self):
        measured = {"fsync": "on", "database_bytes": 1, "samples_ns": [1000] * STARTS}
        self.assertEqual(small_template(measured, [2] * STARTS)["faster"], "template")
        for broken, branch in (({**measured, "fsync": "off"}, [2] * STARTS), (measured, [2]),
                               ({**measured, "samples_ns": [1]}, [2] * STARTS)):
            with self.assertRaises(ValueError):
                small_template(broken, branch)

    def test_seed_destroy_is_checked_after_commands_succeed(self):
        dataset = "tyn/seeds/fixture"
        snapshot = f"{dataset}@seed"
        with (patch("accept_s002.datasets", side_effect=[{dataset, snapshot}, {dataset}]),
              patch("accept_s002.Path.stat", side_effect=FileNotFoundError),
              patch("accept_s002.invoke", side_effect=[f"{MOUNT / 'fixture'}\tyes", "-", "", ""]) as invoke,
              self.assertRaisesRegex(RuntimeError, "remains after undo")):
            cleanup(dataset)
        self.assertEqual(invoke.call_args_list[-2].args[-2:], ("destroy", snapshot))
        self.assertEqual(invoke.call_args_list[-1].args[-2:], ("destroy", dataset))

    def test_fixture_agreement_never_supplies_the_missing_verdict(self):
        for case in CASES:
            capture, verification, _, _, _, initial, _ = synthetic(case)
            rows, _ = verified_rows(verification)
            record = load(case.lower())
            run, = record["runs"]
            capture.update(agent_sessions_gone_at_seal=True, prepared_empty_at_seal=True)
            with self.subTest(case=case):
                result = branch_fixture_agreement(capture, list(initial.values()), rows, run, "match")
                self.assertEqual(result, {"status": "match", "verdict": "UNKNOWN", "reason": "coverage_incomplete", "fixture_facts": "match"})
                self.assertEqual(branch_fixture_agreement(capture, list(initial.values()), rows, run, "pending")["fixture_facts"], "pending")
        capture, verification, _, _, _, initial, _ = synthetic("K02")
        capture.update(agent_sessions_gone_at_seal=True, prepared_empty_at_seal=True, touched=[])
        rows, _ = verified_rows(verification)
        record = load("k02")
        self.assertEqual(branch_fixture_agreement(capture, list(initial.values()), rows, record["runs"][0], "match")["status"], "mismatch")

    def test_prestart_destroy_requires_no_guard_and_exact_identity(self):
        attempt = "a" * 32
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            parent = directory / "workers"
            data = parent / attempt / "data"
            data.mkdir(parents=True)
            dataset = f"tyn/workers/{attempt}"
            identity = (dataset, "99", parent, data)
            guard = data / ".tynbase-worker.lock"
            guard.write_text("unexpected guard\n")
            with self.assertRaisesRegex(ValueError, "startup path"):
                inactive(directory, data, None)
            guard.unlink()
            with (patch("accept_s003_drills.clone_identity", return_value=(dataset, "100", parent, data)),
                  patch("accept_s003_drills.zfs") as command, self.assertRaisesRegex(ValueError, "identity changed")):
                destroy_drill(directory, attempt, {}, identity, None)
            command.assert_not_called()
            with (patch("accept_s003_drills.clone_identity", return_value=identity),
                  patch("accept_s003_drills.zfs", side_effect=[f"{dataset}\n{dataset}@other"]) as command,
                  self.assertRaisesRegex(ValueError, "dependent datasets")):
                destroy_drill(directory, attempt, {}, identity, None)
            self.assertEqual(command.call_count, 1)

    def test_host_receipt_cannot_count_an_unconfirmed_cleanup(self):
        remote = SimpleNamespace(seen=set())
        with self.assertRaises(ValueError):
            record_host_case(remote, {"attempt": "b" * 32, "status": "match"})
        remote.seen.clear()
        record_host_case(remote, {"attempt": "b" * 32, "status": "pending",
                                  "cleanup": {"dataset_present": False, "socket_entries": 0}})

    def test_early_drill_failure_retains_clone_identity(self):
        attempt = "a" * 32
        dataset = f"tyn/workers/{attempt}"
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            manifest = directory / "seed.json"
            manifest.write_text("{}")
            (directory / "attempt").write_text(f"{attempt}\n{dataset}\n")
            def launch(*args, **kwargs):
                kwargs["stderr"].write(f"attempt {attempt} dataset {dataset} (/tmp/tyn-cell-{attempt}/attempt)\n".encode())
                kwargs["stderr"].flush()
                return SimpleNamespace()
            with (patch("accept_s003_drills.seed_path", return_value=manifest),
                  patch("accept_s003_drills.verify_seed_manifest"),
                  patch("accept_s003_drills.seed_identity", return_value=("1", "2", "on")),
                  patch("accept_s003_drills.subprocess.Popen", side_effect=launch),
                  patch("accept_s003_drills.event", side_effect=ValueError("malformed checkpoint")),
                  patch("accept_s003_drills.stop_group"),
                  patch("accept_s003_drills.clone_identity", side_effect=ValueError("unverified clone")),
                  patch("accept_s004.attempt_path", return_value=directory),
                  patch("accept_s004.checked", return_value=f"tyn/workers\n{dataset}\n")):
                receipt = run_drill(directory / "tynbase", "seed", "db", "/bin", directory / "case.sql",
                                    "before-start", {"fault": "before-start", "status": "unfinished"})
            self.assertEqual(receipt["status"], "unfinished")
            self.assertEqual(receipt["attempt"], attempt)
            self.assertEqual(receipt["recovery"]["dataset"], dataset)
            self.assertEqual(receipt["recovery"]["status"], "required")

    def test_eof_supervisor_requests_cleanup_and_retains_receipt(self):
        with tempfile.TemporaryDirectory() as tmp:
            with (patch("accept_s003.fixture_directory", return_value=Path(tmp)),
                  patch("accept_s003.signal.signal"),
                  patch("accept_s003.subprocess.Popen") as launch,
                  patch("accept_s003.select.select", return_value=([object()], [], [])),
                  patch("accept_s003.stop_group")):
                parts = ("_drill", tmp, "/pg", "db", "seed", "before-start")
                process = launch.return_value
                process.poll.return_value = None
                process.wait.return_value = 0
                self.assertEqual(supervise_helper(10, *parts), 4)
                process.terminate.assert_called_once()
                fallback = helper_recovery(parts)
                self.assertEqual(json.loads(Path(fallback["remote_receipt"]).read_text()), fallback)
                self.assertTrue(Path(fallback["transcript_directory"]).is_dir())

    def test_load_host_timeout_closes_ssh_input_and_keeps_remote_receipt(self):
        with tempfile.TemporaryDirectory() as tmp:
            with (patch("accept_s003.fixture_directory", return_value=Path(tmp)),
                  patch("accept_s003.subprocess.Popen") as launch):
                parts = ("_branch_case", tmp, "/pg", "db", "seed", "K01")
                fallback = helper_recovery(parts)
                process = launch.return_value
                watch = io.BytesIO()
                process.stdin = watch
                process.returncode = 0
                observed = {**fallback, "status": "match", "attempt": "a" * 32}
                process.communicate.side_effect = [subprocess.TimeoutExpired("ssh", 1), (json.dumps(observed), "")]
                result = supervised_response(["ssh"], 1, parts)
                self.assertTrue(watch.closed)
                self.assertEqual(result["status"], "unfinished")
                self.assertEqual(result["attempt"], observed["attempt"])

    def test_stock_oracle_requires_verified_teardown_for_every_run(self):
        self.assertFalse(oracle_cleanup_complete({"status": "match"}))
        teardown = {}
        for case in range(1, 21):
            label = f"K{case:02}"
            receipt = {"status": "match", "database_present": False, "roles_remaining": [],
                       "processes_reaped": True, "errors": []}
            teardown[label] = [dict(receipt) for _ in range(2 if case in (16, 17) else 1)]
        self.assertTrue(oracle_cleanup_complete({"teardown": teardown}))
        teardown["K01"][0]["database_present"] = True
        self.assertFalse(oracle_cleanup_complete({"teardown": teardown}))


if __name__ == "__main__":
    unittest.main()
