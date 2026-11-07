"""Checks of generate.py that need no server: python fixtures/orders/test_arguments.py"""

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

GENERATE = Path(__file__).with_name("generate.py")


def run(*arguments, path="/nonexistent"):
    done = subprocess.run(
        [sys.executable, GENERATE, *arguments],
        env={"PATH": path}, capture_output=True, text=True,
    )
    return done.returncode, json.loads(done.stdout.splitlines()[-1])["status"], done.stderr


class Arguments(unittest.TestCase):
    def refused(self, *arguments):
        code, status, message = run(*arguments)
        self.assertEqual((code, status), (2, "usage"), arguments)
        # Refused because of the arguments, before psql was looked for.
        self.assertNotIn("psql", message, arguments)

    def test_names(self):
        for name in ("", "orders", "postgres", "template1", "tyn_", "TYN_a", "tyn_A", "xtyn_a",
                     "tyn_a\n", "tyn_a b", "tyn_é", 'tyn_a"; DROP DATABASE x; --', "tyn_a'",
                     "tyn_a host=elsewhere", "postgresql://tyn_a", "tyn_" + "a" * 60):
            self.refused("--database", name, "--rows", "100")

    def test_sizes(self):
        for rows in ("", "0", "8", "-1", "1e3", "1_000", " 100", "33000001", "9" * 5000):
            self.refused("--database", "tyn_a", f"--rows={rows}")
        self.refused("--database", "tyn_a")
        self.refused("--database", "tyn_a", "--rows", "100", "--full")
        self.refused("--rows", "100")
        self.refused("--database", "tyn_a", "--rows", "100", "--password", "x")

    def test_good_arguments_reach_psql(self):
        for size in (("--rows", "9"), ("--rows", "33000000"), ("--full",), ("--rows", "9", "--wide")):
            code, status, message = run("--database", "tyn_" + "a" * 59, *size)
            self.assertEqual((code, status), (2, "usage"))
            self.assertIn("psql is not installed", message)

    def test_failures_of_psql(self):
        # 2 on the first call means no server. Everything else is unfinished.
        for psql_code, expected in ((2, (2, "usage")), (1, (4, "unfinished")), (3, (4, "unfinished"))):
            with tempfile.TemporaryDirectory() as folder:
                fake = Path(folder, "psql")
                fake.write_text(f"#!/bin/sh\necho secret-host >&2\nexit {psql_code}\n")
                fake.chmod(0o755)
                code, status, message = run("--database", "tyn_a", "--rows", "9", path=folder)
                self.assertEqual((code, status), expected)
                if psql_code == 2:
                    self.assertNotIn("secret-host", message)


if __name__ == "__main__":
    unittest.main()
