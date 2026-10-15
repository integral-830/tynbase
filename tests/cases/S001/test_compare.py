"""Runs the compare command on every case and checks its last line."""

import hashlib
import json
import subprocess
import tempfile
import unittest
from pathlib import Path

from make_cases import HERE

ROOT = HERE.parents[2]
# 30 pairs use a bootstrap, so only bounds are fixed for them.
BOUNDS_30 = {"identical_30": (-1e-9, 1e-9), "slower_30": (0.09, 0.11)}


def compare(name):
    with tempfile.TemporaryDirectory() as folder:
        run = Path(folder)
        (run / "raw").mkdir()
        paths = []
        for side in "ab":
            path = run / f"record-{side}.json"
            record = json.loads((HERE / name / path.name).read_text())
            # The numerical fixtures keep placeholder raw files. Materialize them for the CLI.
            record["raw_samples"] = []
            for pair in record["pairs"]:
                number = pair["pair"]
                sample = f"raw/pair-{number:03}-{side.upper()}.csv"
                data = f"pair,side\n{number},{side}\n".encode()
                (run / sample).write_bytes(data)
                record["raw_samples"].append({"file": sample, "sha256": hashlib.sha256(data).hexdigest()})
            path.write_text(json.dumps(record))
            paths.append(str(path))
        command = ["cargo", "run", "-q", "--locked", "-p", "tyn-bench", "--", "compare", *paths]
        return subprocess.run(command, cwd=ROOT, capture_output=True, text=True, timeout=600)


def find(value, key):
    """The first object stored under key, at any depth."""
    if isinstance(value, dict):
        if isinstance(value.get(key), dict):
            return value[key]
        value = list(value.values())
    if isinstance(value, list):
        for item in value:
            found = find(item, key)
            if found is not None:
                return found
    return None


class Compare(unittest.TestCase):
    def test_cases(self):
        names = sorted(p.parent.name for p in HERE.glob("*/expected.json"))
        self.assertTrue(names)
        for name in names:
            with self.subTest(name):
                self.check(name)

    def check(self, name):
        expected = json.loads((HERE / name / "expected.json").read_text())
        done = compare(name)
        lines = done.stdout.strip().splitlines()
        self.assertTrue(lines, done.stderr)
        last = json.loads(lines[-1])
        self.assertEqual(
            (done.returncode, last.get("status"), last.get("verdict")),
            (expected["exit"], expected["status"], expected["verdict"]),
            done.stderr,
        )
        for metric, numbers in expected.get("metrics", {}).items():
            found = find(last, metric)
            self.assertIsNotNone(found, f"no interval for {metric}")
            for key, want in numbers.items():
                got = found.get(key, found.get(key.replace("_", "-")))
                self.assertIsNotNone(got, f"{metric} has no {key}")
                self.assertAlmostEqual(got, want, delta=1e-6, msg=f"{metric} {key}")
        if name in BOUNDS_30:
            low, high = BOUNDS_30[name]
            for metric in ("commit_p99_us", "commit_mean_us"):
                found = find(last, metric)
                self.assertIsNotNone(found, f"no interval for {metric}")
                for key in ("estimate", "low", "high"):
                    self.assertTrue(low <= found[key] <= high, f"{metric} {key} {found[key]}")


if __name__ == "__main__":
    unittest.main()
