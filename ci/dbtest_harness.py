"""The harness and the checker together: a wrong row must be noticed."""
import json
import pathlib
import shutil
import subprocess
import unittest

ROOT = pathlib.Path(__file__).resolve().parent.parent
RESULTS = ROOT / "bench" / "results" / "S000"


class WrongRow(unittest.TestCase):
    def test_wrong_row_is_detected(self):
        before = set(RESULTS.glob("*"))
        try:
            done = subprocess.run(
                ["cargo", "run", "-q", "--locked", "-p", "tyn-bench", "--", "run", "BM-00", "--profile", "P0",
                 "--host", "test", "--database", "tyn_wrong_row", "--inject", "wrong-row"],
                cwd=ROOT, capture_output=True, text=True, timeout=600)
            last = json.loads(done.stdout.strip().splitlines()[-1])
            self.assertEqual((done.returncode, last["status"]), (1, "mismatch"), done.stderr[-2000:])
            self.assertIn("wrong_row", last["detected"])
        finally:
            for new in set(RESULTS.glob("*")) - before:
                shutil.rmtree(new)


if __name__ == "__main__":
    unittest.main()
