"""The public policy inputs name real files and carry no expected result."""
import json
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent


class Policies(unittest.TestCase):
    def test_inputs_only(self):
        for case in ("N21", "N22", "N23"):
            text = (HERE / case / "policy.json").read_text()
            for word in ("verdict", "reason", "touched", "final", "FAIL", "PASS"):
                self.assertNotIn(f'"{word}', text, case)
            for name, sub in json.loads(text)["subcases"].items():
                for file in filter(None, (sub["setup"], sub["script"])):
                    self.assertTrue((HERE / case / file).is_file(), f"{case}/{name}")
                for table, keys in sub["goal"].items():
                    self.assertLessEqual(set(keys), set(sub["allowed"][table]), f"{case}/{name}")


if __name__ == "__main__":
    unittest.main()
