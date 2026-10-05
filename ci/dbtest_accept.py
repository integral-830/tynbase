"""The accept path on a throwaway local server: ci/with_postgres.py python ci/unit.py ci/dbtest_accept.py

It is a dry run. It proves that the steps fit the real tools, and nothing about any limit.
"""
import json
import pathlib
import subprocess
import sys
import unittest

ROOT = pathlib.Path(__file__).resolve().parent.parent


def accept(*arguments):
    done = subprocess.run([sys.executable, "-B", "ci/run", "accept", "S000", *arguments], cwd=ROOT,
                          capture_output=True, text=True, timeout=1200)
    return done.returncode, json.loads(done.stdout.splitlines()[-1]), done.stderr


class Server(unittest.TestCase):
    def test_every_step_runs_and_nothing_passes(self):
        code, out, err = accept("--dry-run")
        self.assertEqual((code, out["status"], out["evidence"]), (3, "inconclusive", False), err)
        summary = json.loads((pathlib.Path(out["results"]) / "accept.json").read_text())
        self.assertEqual([s["step"] for s in summary["steps"] if s["done"]],
                         ["loads", "scripts", "cases", "broken_k02", "killed_server", "truncated_export", "bm00a", "bm00b",
                          "undo"])

    def test_a_server_on_the_same_host_is_refused(self):
        code, out, err = accept("--host", "H1")
        self.assertEqual((code, out["status"]), (2, "usage"), err)
        self.assertIn("another host", err)


if __name__ == "__main__":
    unittest.main()
