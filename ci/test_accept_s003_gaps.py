"""Fake-command checks for S002 undo, S003 diagnostic cleanup, and branch grades."""

import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from accept_s002 import MOUNT, cleanup
from accept_s003 import record_host_case
from accept_s003_cases import branch_grade, load
from accept_s003_drills import destroy_drill, inactive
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

    def test_branch_grades_use_observed_keys_and_final_rows(self):
        for case in CASES:
            capture, verification, _, _, _, initial, _ = synthetic(case)
            rows, _ = verified_rows(verification)
            record = load(case.lower())
            run, = record["runs"]
            capture.update(writers_gone=True, prepared_empty=True)
            with self.subTest(case=case):
                result = branch_grade(capture, list(initial.values()), rows, record, run, "match")
                self.assertEqual(result, {"status": "match", "verdict": run["verdict"], "reason": run["reason"]})
                self.assertEqual(branch_grade(capture, list(initial.values()), rows, record, run, "pending")["verdict"], "UNKNOWN")
        capture, verification, _, _, _, initial, _ = synthetic("K02")
        capture.update(writers_gone=True, prepared_empty=True, touched=[])
        rows, _ = verified_rows(verification)
        record = load("k02")
        self.assertEqual(branch_grade(capture, list(initial.values()), rows, record, record["runs"][0], "match")["status"], "mismatch")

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


if __name__ == "__main__":
    unittest.main()
