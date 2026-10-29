"""Check the hand-written oracle projections without a reducer or PostgreSQL."""

import json
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]


def load(path):
    return json.loads(path.read_text())


class Expected(unittest.TestCase):
    def setUp(self):
        self.expected = load(HERE / "expected.json")

    def test_every_due_k_case_agrees_with_the_stock_oracle(self):
        cases = self.expected["k_cases"]
        self.assertEqual(set(cases), {f"K{i:02}" for i in (*range(1, 15), 19)})
        self.assertEqual(set(self.expected["pending_k_cases"]), {"K15", "K16", "K17", "K18", "K20"})
        for case, observed in cases.items():
            with self.subTest(case=case):
                stock = load(ROOT / "fixtures" / "kcases" / f"{case.lower()}.json")["runs"][0]
                self.assertEqual(observed["differences"], stock["changes"])
                self.assertEqual(observed["touched"], stock["committed_keys"])
                self.assertEqual(observed["unchanged_touched"],
                                 [key for key in stock["committed_keys"] if key not in stock["changes"]])

    def test_failed_input_withholds_all_three_facts(self):
        outcomes = {case["id"]: case["expected"] for case in self.expected["stream_cases"]}
        self.assertEqual(outcomes["unterminated_transaction"], {"status": "error", "result": None})
        self.assertEqual(outcomes["commit_positions_reversed"], {"status": "error", "result": None})
        self.assertEqual(outcomes["truncate"],
                         {"status": "incomplete", "reason": "truncate_unresolved", "result": None})

    def test_g04_facts_match_final_rows_and_fixture(self):
        record = ROOT / self.expected["generated_case"]
        case = load(record)
        expected = case["transaction"]["expected"]
        script = (record.parent / case["transaction"]["script"]).read_text()
        self.assertIn("ROLLBACK TO SAVEPOINT skipped_write;", script)
        self.assertIn("ON CONFLICT", script)
        self.assertEqual(expected["differences"], {key: [before, expected["final"][key]]
                                                  for key, before in case["seed"].items()
                                                  if before != expected["final"][key]})
        self.assertEqual(expected["touched"], ["7", "8", "10"])
        self.assertEqual(expected["unchanged_touched"], ["8", "10"])
        self.assertEqual(expected["committed_row_changes"], 5)
