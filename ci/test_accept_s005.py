"""The plain-server S005 runner. Pure tests: no host, server or database."""

import inspect
import unittest

from accept import ROOT
from accept_s004 import key_bytes
from accept_s004_checks import conditions
import accept_s005
from accept_s005 import both, combined, key_parity, mutate, parity, read_ledger


class S005(unittest.TestCase):
    def test_the_three_servers_are_ended_cleanly_on_a_timeout(self):
        source = inspect.getsource(accept_s005.postgres_run)
        self.assertIn("run_server_command(", source)
        self.assertNotIn("subprocess.run(", source)

    def test_the_removed_check_still_finds_its_lines(self):
        source = (ROOT / "crates/tyn-core/src/reduce.rs").read_text()
        self.assertNotEqual(mutate(source), source)
        with self.assertRaises(ValueError):
            mutate("fn reduce() {}")

    def test_nothing_matches_without_a_result(self):
        self.assertEqual(combined([]), "pending")
        self.assertEqual(combined(["match", "pending"]), "pending")
        self.assertEqual(combined(["match", "unfinished"]), "pending")
        self.assertEqual(combined(["pending", "mismatch"]), "mismatch")
        self.assertEqual(conditions("S005")["removed_first_image_check"]["status"], "pending")

    def test_parity_compares_the_log_with_the_ledger(self):
        entry = {"relation": 5, "key": "07"}
        facts = {"keys": [{**entry, "first": ["7", "0", "x"], "last": ["7", "1", "x"]}], "differences": [entry],
                 "touched": [entry], "unchanged_touched": []}
        capture = {**facts, "frames": [{"kind": "begin"}]}
        ledger = {"complete": True, "live": True, "records": [["old", []]]}
        same = lambda records: facts
        self.assertEqual(parity(capture, ledger, same), "match")
        self.assertEqual(parity(capture, ledger, lambda records: {**facts, "touched": []}), "mismatch")
        wrong = {**facts, "keys": [{**facts["keys"][0], "last": None}]}
        self.assertEqual(parity(capture, ledger, lambda records: wrong), "mismatch")
        # Missing, unproven or copied input never matches.
        for log, other in (({}, ledger), (facts, ledger), (capture, {}), (capture, capture),
                           (capture, {**ledger, "complete": False}), (capture, {**ledger, "live": False})):
            self.assertEqual(parity(log, other, same), "pending")

        def refused(records):
            raise ValueError("the reducer gave no result")

        self.assertEqual(parity(capture, ledger, refused), "pending")

    def test_the_key_ledger_is_compared_beside_the_append_ledger(self):
        seed, last = ["7", "0", "x"], ["7", "1", "x"]
        entry = [{"relation": 5, "key": key_bytes("7")}]
        capture = {"keys": [{**entry[0], "first": seed, "last": last}], "differences": entry, "touched": entry,
                   "unchanged_touched": []}
        ledger = {"complete": True, "keys": ["7"], "rows": [last]}
        self.assertEqual(key_parity(capture, 5, {"7": seed}, ledger), "match")
        self.assertEqual(key_parity(capture, 5, {"7": seed}, {**ledger, "keys": []}), "mismatch")
        self.assertEqual(key_parity(capture, 5, {"7": seed}, {**ledger, "complete": False}), "pending")
        self.assertEqual(key_parity({}, 5, {"7": seed}, ledger), "pending")
        for append, key, status in (("match", "match", "match"), ("pending", "match", "pending"),
                                    ("match", "pending", "pending"), ("match", "mismatch", "mismatch"),
                                    ("mismatch", "match", "mismatch")):
            self.assertEqual(both(append, key)["status"], status)

    def test_an_empty_ledger_counts_only_while_it_still_records(self):
        def server(count):
            answers = iter(["tyn_capture.r_5", "0", "[]", str(count)])
            return read_ledger(lambda sql: next(answers), lambda sql: None)

        self.assertEqual((server(1)["live"], server(0)["live"]), (True, False))


if __name__ == "__main__":
    unittest.main()
