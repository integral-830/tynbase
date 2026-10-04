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
        run_dir = None
        try:
            done = subprocess.run(
                ["cargo", "run", "-q", "--locked", "-p", "tyn-bench", "--", "run", "BM-00", "--profile", "P0",
                 "--host", "test", "--database", "tyn_wrong_row", "--inject", "wrong-row"],
                cwd=ROOT, capture_output=True, text=True, timeout=600)
            last = json.loads(done.stdout.strip().splitlines()[-1])
            run_dir = last.get("run_dir")
            self.assertEqual((done.returncode, last["status"]), (1, "mismatch"), done.stderr[-2000:])
            self.assertIn("wrong_row", last["detected"])
        finally:
            # Remove only the folder this run reported.
            if run_dir and (ROOT / run_dir).resolve().parent == RESULTS.resolve():
                shutil.rmtree(ROOT / run_dir)


if __name__ == "__main__":
    unittest.main()
