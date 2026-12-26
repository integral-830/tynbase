"""Checks of the check runner itself. No server is needed."""
import importlib.machinery
import importlib.util
import io
import pathlib
import sys
import time
import tomllib
import unittest

CI = pathlib.Path(__file__).resolve().parent
loader = importlib.machinery.SourceFileLoader("ci_run", str(CI / "run"))
ci_run = importlib.util.module_from_spec(importlib.util.spec_from_loader("ci_run", loader))
loader.exec_module(ci_run)


class Runner(unittest.TestCase):
    def suite(self, seconds=30):
        s = ci_run.Suite("check", io.StringIO())
        s.deadline = time.monotonic() + seconds
        return s

    def outcome(self, code, seconds=30):
        with self.assertRaises(ci_run.Failed) as caught:
            self.suite(seconds).run(sys.executable, "-c", code)
        return caught.exception.status, caught.exception.code

    def test_failure_is_a_mismatch(self):
        self.assertEqual(self.outcome("raise SystemExit(1)"), ("mismatch", 1))

    def test_unfinished_stays_unfinished(self):
        self.assertEqual(self.outcome("raise SystemExit(4)"), ("unfinished", 4))

    def test_killed_command_is_unfinished(self):
        self.assertEqual(self.outcome("import os; os.kill(os.getpid(), 9)"), ("unfinished", 4))

    def test_time_limit(self):
        start = time.monotonic()
        self.assertEqual(self.outcome("import time; time.sleep(60)", 0.5), ("unfinished", 4))
        self.assertLess(time.monotonic() - start, 25)

    def test_empty_suite_cannot_pass(self):
        with self.assertRaises(ci_run.Failed):
            self.suite().tests("no_such_test_*.py")

    def test_every_pin_has_a_checksum(self):
        pins = tomllib.loads((CI.parent / "versions.toml").read_text())
        sums = [pins["rust"]["sha256"], *pins["postgresql"]["files"].values(),
                *(v["sha256"] for v in pins["python"].values() if isinstance(v, dict))]
        self.assertEqual(len(sums), 8)
        for s in sums:
            self.assertRegex(s, "^[0-9a-f]{64}$")


if __name__ == "__main__":
    unittest.main()
