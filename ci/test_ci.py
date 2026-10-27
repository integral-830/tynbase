"""Checks of the check runner itself. No server is needed."""
import importlib.machinery
import importlib.util
import io
import pathlib
import subprocess
import sys
import tempfile
import time
import tomllib
import unittest
from unittest import mock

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

    def test_accept_replaces_the_runner_process(self):
        for step, script in (("S000", "accept.py"), ("S001", "accept_s001.py"),
                             ("S002", "accept_s002.py"), ("S003", "accept_s003.py")):
            with self.subTest(step=step):
                args = [step, "--host", "H1", "--host-facts", "facts.txt"]
                with (mock.patch.object(sys, "argv", ["ci/run", "accept", *args]),
                      mock.patch.object(ci_run.os, "execv", side_effect=SystemExit(4)) as replace,
                      mock.patch.object(ci_run.subprocess, "call", return_value=4)):
                    with self.assertRaisesRegex(SystemExit, "4"):
                        ci_run.main()
                replace.assert_called_once_with(sys.executable, [*ci_run.PY, str(CI / script), *args])

    def unit(self, body, name="test_x.py"):
        with tempfile.TemporaryDirectory() as tmp:
            path = pathlib.Path(tmp, name)
            path.write_text("import unittest\n" + body)
            return subprocess.run([sys.executable, "-B", CI / "unit.py", path], capture_output=True).returncode

    def test_one_file(self):
        case = "class T(unittest.TestCase):\n    def test_a(self):\n        "
        self.assertEqual(self.unit(case + "pass\n"), 0)
        self.assertEqual(self.unit(case + "self.fail()\n"), 1, "a file without unittest.main() must still fail")
        self.assertEqual(self.unit(case + "self.skipTest('x')\n"), 2)
        self.assertEqual(self.unit(""), 2)
        self.assertEqual(self.unit("import no_such_module\n"), 4)
        self.assertEqual(self.unit("raise SystemExit(0)\n"), 4)

    def test_every_pin_has_a_checksum(self):
        pins = tomllib.loads((CI.parent / "versions.toml").read_text())
        sums = [pins["rust"]["sha256"], *pins["postgresql"]["files"].values(),
                *(v["sha256"] for v in pins["python"].values() if isinstance(v, dict))]
        self.assertEqual(len(sums), 8)
        for s in sums:
            self.assertRegex(s, "^[0-9a-f]{64}$")


if __name__ == "__main__":
    unittest.main()
