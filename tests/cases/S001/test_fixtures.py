"""Checks the case files themselves. Does not need the compare command."""

import json
import math
import unittest

from make_cases import EXIT, HERE, files

REFUSED = {"missing_field", "unknown_format", "wrong_type"}


def load(path):
    return json.loads((HERE / path).read_text())


class Fixtures(unittest.TestCase):
    def test_files_match_the_generator(self):
        made = files()
        for path, text in made.items():
            self.assertEqual((HERE / path).read_text(), text, path)
        on_disk = {p.relative_to(HERE).as_posix() for p in HERE.glob("*/*.json")}
        self.assertEqual(on_disk, set(made))

    def test_records_are_well_formed(self):
        good = load("identical_10/record-a.json")
        for folder in sorted(p.parent for p in HERE.glob("*/expected.json")):
            name = folder.name
            a, b = (load(f"{name}/record-{s}.json") for s in "ab")
            broken = [
                r
                for r in (a, b)
                if set(r) != set(good)
                or r["format"] != "tyn-run/1"
                or not isinstance(r["censored"], int)
            ]
            self.assertEqual(len(broken), 1 if name in REFUSED else 0, name)
            for r in (a, b):
                for entry in r["pairs"]:
                    self.assertEqual(set(entry["metrics"]), set(good["pairs"][0]["metrics"]))

    def test_expected_results_are_consistent(self):
        verdicts = {"match": "no_difference", "mismatch": "difference",
                    "inconclusive": "inconclusive", "usage": None}
        for path in HERE.glob("*/expected.json"):
            e = json.loads(path.read_text())
            self.assertEqual(e["exit"], EXIT[e["status"]], path)
            self.assertEqual(e["verdict"], verdicts[e["status"]], path)

    def test_numbers_match_the_closed_form(self):
        # Half the pairs at +j and half at -j: the standard error of the log is j/3.
        for name, ratio, j in (("identical_10", 1.0, 0.0),
                               ("slower_10", 1.10, 0.002),
                               ("noisy_10", 1.0, 0.08)):
            for metric, m in load(f"{name}/expected.json")["metrics"].items():
                half = 2.93 * j / 3
                for key, want in (("estimate", ratio - 1),
                                  ("low", ratio * math.exp(-half) - 1),
                                  ("high", ratio * math.exp(half) - 1)):
                    self.assertAlmostEqual(m[key], want, delta=1e-8, msg=(name, metric, key))


if __name__ == "__main__":
    unittest.main()
