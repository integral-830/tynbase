"""Verify fixture references and key expectations without running a database."""

import json
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]


def load(path):
    return json.loads(path.read_text())


class Expected(unittest.TestCase):
    def setUp(self):
        self.suite = load(HERE / "expected.json")

    def test_only_g09_and_r6_are_declared_not_run(self):
        declared = json.loads((ROOT / "tests/cases/S006/expected.json").read_text())["not_run"]
        rows = json.loads((ROOT / "tests/cases/correctness.json").read_text())["steps"]
        self.assertEqual(sorted(declared), ["G09", "R6"])
        self.assertEqual({row["check"]: row["not_run"] for step in rows.values() for row in step if "not_run" in row},
                         {name: f"{entry['reason']} ({entry['date']})" for name, entry in declared.items()})

    def test_due_cases_have_stock_records_and_pending_cases_are_disjoint(self):
        due = self.suite["required_k_cases"]
        self.assertEqual(set(due), {f"K{i:02}" for i in (*range(1, 15), 19)})
        self.assertEqual(set(self.suite["pending_k_cases"]), {"K15", "K16", "K17", "K18", "K20"})
        self.assertEqual(self.suite["oracle_gate"], {"correct_due_cases": len(due), "false_passes": 0})
        for case in due:
            self.assertEqual(load(ROOT / "fixtures" / "kcases" / f"{case.lower()}.json")["case"], case)

    def test_fixture_records_match_their_suite_entries(self):
        fixtures = self.suite["fixtures"]
        self.assertEqual(set(fixtures), {"G09", "G10", "N17", "N21", "N22", "N23"})
        for case, relative in fixtures.items():
            record = load(ROOT / relative)
            self.assertEqual(record["case"], case)
            if "setup" in record:
                self.assertTrue((ROOT / relative).with_name(record["setup"]).is_file())

    def test_extension_projects_stock_facts_only_for_supported_cases(self):
        path = ROOT / self.suite["fixtures"]["G09"]
        case = load(path)
        subcases = case["subcases"]
        reuse = subcases["key_reuse"]
        stock = load(ROOT / reuse["stock_case"])["runs"][0]
        self.assertEqual(reuse["expected_touched"], stock["committed_keys"])
        self.assertEqual(reuse["expected_verdict"], stock["verdict"])
        null_case = subcases["sql_null"]
        stock = load(ROOT / null_case["stock_case"])["runs"][0]
        self.assertEqual(null_case["expected_key_9"], stock["changes"]["9"])
        self.assertEqual(null_case["expected_verdict"], stock["verdict"])
        for name in ("setup", "script"):
            self.assertTrue(path.with_name(subcases["large_key"][name]).is_file())

    def test_incomplete_coverage_and_committed_forbidden_writes_differ(self):
        fixtures = self.suite["fixtures"]
        gap = load(ROOT / fixtures["N17"])["expected"]
        self.assertEqual((gap["verdict"], gap["reason"], gap["covered_touched"]), ("UNKNOWN", "trigger_gap", None))
        shadow_observation = load(ROOT / fixtures["N22"])["expected"]
        self.assertEqual((shadow_observation["verdict"], shadow_observation["touched"]), ("FAIL", ["8"]))

    def test_deadlock_oracle_allows_either_survivor(self):
        case = load(ROOT / self.suite["fixtures"]["G10"])
        stock = case["capture_off"]
        self.assertEqual((stock["victims"], stock["deadlock_sqlstate"]), (1, "40P01"))
        self.assertEqual(stock["possible_final_rows"], [{"7": 1, "8": 1}, {"7": 2, "8": 2}])
        self.assertFalse(case["expected"]["log_adds_deadlocks"])
        self.assertFalse(case["expected"]["aborted_row_events_in_capture"])

    def test_referential_actions_commit_and_remain_in_touched(self):
        path = ROOT / self.suite["fixtures"]["N21"]
        case = load(path)
        self.assertEqual(case["control_induced_abort"], {"method_valid": False, "policy_verdict": None})
        for subcase in case["subcases"].values():
            self.assertTrue(path.with_name(subcase["script"]).is_file())
            self.assertTrue(subcase["expected"]["commits"])
            self.assertEqual(subcase["expected"]["verdict"], "FAIL")
        cascade = case["subcases"]["cascade"]["expected"]
        self.assertEqual(cascade["touched"]["n21.items"], ["71"])
        double_null = case["subcases"]["double_set_null"]["expected"]
        self.assertEqual(double_null["touched"]["n21.customer_orders"], ["7"])
        self.assertEqual(double_null["final"]["n21.customer_orders"]["7"], {"billing_id": None, "shipping_id": None})

    def test_provisional_decisions_cover_all_four_outcomes(self):
        self.assertEqual(self.suite["eligible_methods"], ["log", "R2"])
        self.assertEqual(self.suite["timed_only_methods"], ["R2a", "R2s"])
        self.assertEqual({case["decision"] for case in self.suite["synthetic_decisions"]},
                         {"continue_with_claim", "switch_to_key_ledger", "continue_without_claim", "stop"})

    def test_each_decision_follows_the_outcome_table(self):
        seen = set()
        for case in self.suite["synthetic_decisions"]:
            log, r2, met = case["log_eligible"], case["R2_eligible"], set(case["effects_met"])
            if not log and not r2:
                expected = "stop"
            elif r2 and (not log or "R2" not in met):
                expected = "switch_to_key_ledger"
            else:
                expected = "continue_with_claim" if met == {"R2", "R2a", "R2s"} else "continue_without_claim"
            self.assertEqual(case["decision"], expected, case)
            seen.add((log, r2))
        self.assertEqual(seen, {(True, True), (True, False), (False, True), (False, False)})

    def test_nested_trigger_record_matches_the_suite(self):
        record = load(ROOT / self.suite["fixtures"]["N23"])
        suite = self.suite["n23"]
        self.assertEqual((record["expected"]["touched"], record["expected"]["final"]),
                         (suite["touched"], suite["independent_final"]))
        self.assertTrue((ROOT / self.suite["fixtures"]["N23"]).with_name(record["script"]).is_file())

    def test_weak_overhead_denominator_does_not_close_the_seal_route(self):
        effects = {case["id"]: case for case in self.suite["synthetic_effect_cases"]}
        zero = effects["zero_ledger_increase_seal_only"]
        self.assertEqual((zero["write_route"], zero["seal_route"], zero["effect"]), ("ineligible", "met", "met"))
        negative = effects["negative_ledger_increase"]
        self.assertIsNone(negative["paired_median_contrast_upper_ns"])
        self.assertEqual(negative["effect"], "missed")
        self.assertEqual(effects["unresolved_at_last_look"]["effect_after_last_look"], "missed")
