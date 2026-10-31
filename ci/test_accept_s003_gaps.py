"""Fake-command checks for S002 undo, S003 diagnostic cleanup, and branch grades."""

import io
import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from accept_s002 import MOUNT, cleanup
from accept_s003 import helper_recovery, oracle_cleanup_complete, record_host_case, supervise_helper, supervised_response
from accept_s003_cases import branch_fixture_agreement, load
from accept_s003_drills import destroy_drill, inactive, run_drill
from accept_s004 import CASES, verified_rows
from test_accept_s004 import synthetic


class RunnerGaps(unittest.TestCase):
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
                self.assertEqual(result, {"status": "pending", "verdict": "UNKNOWN", "reason": "coverage_incomplete", "fixture_facts": "match"})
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
