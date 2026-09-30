"""Runs validate.py and its self-test: python fixtures/kcases/test_cases.py"""

import subprocess
import sys
import unittest
from pathlib import Path

VALIDATE = Path(__file__).with_name("validate.py")


class Cases(unittest.TestCase):
    def run_validate(self, *arguments):
        done = subprocess.run([sys.executable, VALIDATE, *arguments], capture_output=True, text=True)
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)

    def test_records(self):
        self.run_validate()

    def test_self_test(self):
        self.run_validate("self-test")


if __name__ == "__main__":
    unittest.main()
