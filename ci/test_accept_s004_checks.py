"""Pure conformance, receipt/fault and component checks; no PostgreSQL or benchmark."""

import io
import json
from pathlib import Path
import struct
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from accept import ROOT
from accept_s004_checks import (drop_judged_copy, measured_read, FUTURE, LATER, check_g04, check_reducer_undo, check_status, compare_recovered_trace, component_sample, conditions, copy_rows,
                                fault_result, marker_boundaries, observed_interval, pending_checks, prior_stock_receipt,
                                psql_fault, quota_result, test_receipt)
from test_accept_s004 import CASES, MANIFEST, OID, synthetic


def copy(messages):
    return b"PGCOPY\n\xff\r\n\x00" + b"\0" * 8 + b"".join(
        struct.pack(">hi", 1, len(message)) + message for message in messages) + b"\xff\xff"


def marker(kind):
    payload = b"\n".join((b"tyn-marker/1", kind, b"a" * 32, b"1", b"b" * 64, b"boot", b"pool", b"42"))
    return b"M\x01" + b"\0" * 8 + b"tyn\0" + struct.pack(">I", len(payload)) + payload


class Checks(unittest.TestCase):
    def test_due_checks_are_independent_of_future_cases(self):
        s004, s005 = conditions("S004"), conditions("S005")
        self.assertNotIn("G04_log", s004)
        self.assertNotIn("branch_policy_verdicts", s004)
        self.assertNotIn("branch_policy_verdicts", s005)
        self.assertEqual({name: (entry["status"], entry["due_step"]) for name, entry in LATER.items()},
                         {"branch_policy_verdicts": ("pending", "S010")})
        self.assertNotIn("quota_during_read", s005)
        self.assertEqual(set(FUTURE), {"K15", "K16", "K17", "K18", "K20"})
        cases = [{"status": "match"} for _ in CASES]
        self.assertEqual(check_status(cases, s005), "inconclusive")
        for entry in s005.values():
            entry["status"] = "match"
        self.assertEqual(pending_checks(s005), [])
        self.assertEqual(check_status(cases, s005), "match")
        s005["G04_log"]["status"] = "mismatch"
        self.assertEqual(check_status(cases, s005), "mismatch")

    def test_host_conformance_must_name_every_executed_test(self):
        self.assertFalse(test_receipt(0, "running 0 tests", ["required"]))
        self.assertFalse(test_receipt(1, "test required ... ok", ["required"]))
        self.assertFalse(test_receipt(0, "test required ... ok\ntest required ... ok", ["required"]))
        self.assertTrue(test_receipt(0, "test required ... ok\ntest another ... ok", ["required", "another"]))

    def test_copy_boundary_and_real_warning_witness(self):
        messages = [b"B", marker(b"OPEN"), b"C", b"B", b"R", b"U", b"C", b"B", marker(b"SEAL"), b"C"]
        stream = copy(messages)
        rows = copy_rows(stream)
        self.assertTrue(marker_boundaries(rows))
        self.assertFalse(marker_boundaries(copy_rows(copy(messages[:-1]))))
        with self.assertRaises(ValueError):
            copy_rows(stream[:-4])
        with tempfile.TemporaryDirectory() as tmp:
            witness = Path(tmp) / "witness.json"
            sql = b"COPY (\n SELECT data FROM pg_catalog.pg_logical_slot_peek_binary_changes('publication_names', 'tyn_all')) TO STDOUT (FORMAT binary);\n"
            for mode in ("warning", "cut", "cut-0", "unknown", "nonce", "host", "pool", "attempt", "epoch", "remove-seal", "misorder"):
                out, err = io.BytesIO(), io.BytesIO()
                warning = b"WARNING: tyn_s004_acceptance_warning\n" if mode == "warning" else b""
                with (patch("accept_s004_checks.sys.stdin", SimpleNamespace(buffer=io.BytesIO(sql))),
                      patch("accept_s004_checks.sys.stdout", SimpleNamespace(buffer=out)),
                      patch("accept_s004_checks.sys.stderr", SimpleNamespace(buffer=err)),
                      patch("accept_s004_checks.subprocess.run", return_value=SimpleNamespace(stdout=stream, stderr=warning, returncode=0)) as command):
                    self.assertEqual(psql_fault("/pg/psql", str(witness), mode, ["-f", "-"]), 0)
                observation = json.loads(witness.read_text())
                self.assertTrue(observation["committed_boundary_messages"])
                self.assertTrue(observation["fault_applied"])
                self.assertNotIn("b" * 64, witness.read_text())
                if mode == "warning":
                    self.assertIn(b"RAISE WARNING", command.call_args.kwargs["input"])
                    self.assertEqual(out.getvalue(), stream)
                elif mode.startswith("cut"):
                    with self.assertRaises(ValueError):
                        copy_rows(out.getvalue())
                elif mode in ("nonce", "host", "pool", "attempt", "epoch", "remove-seal", "misorder"):
                    self.assertFalse(marker_boundaries(copy_rows(out.getvalue())))
                else:
                    self.assertTrue(any(row[2].startswith(b"?") for row in copy_rows(out.getvalue())))
                receipt = {"exit_code": 4}
                fault_result(receipt, observation, mode, True, True, "evidence read incomplete")
                self.assertEqual(receipt["status"], "match")
                fault_result(receipt, observation, mode, False, False, "")
                self.assertEqual(receipt["status"], "mismatch")

    def test_a_quota_read_is_held_for_the_control_and_the_quota_is_restored(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / ".s.PGSQL.50000.lock").write_text(f"7\n{root}\n")
            witness = root / "witness.json"
            (root / "control-done").touch()
            (root / "committed.sql").write_bytes(b"SELECT committed;")
            calls = []
            clone = f"tyn/workers/{'a' * 32}"

            def zfs(*command):
                calls.append(command)
                if "available" in command:
                    return "0\n"
                # Before the sync ZFS does not count the unwritten rows yet.
                used = 5000 if ("sudo", "-n", "zpool", "sync", "tyn") in calls else 10
                return f"{clone}\t{used}\t900000\n" if "list" in command else ""

            sql = b"COPY (\n SELECT data FROM pg_catalog.pg_logical_slot_peek_binary_changes(x)) TO STDOUT;"
            done = SimpleNamespace(returncode=3, stdout=b"", stderr=b"ERROR:  could not write to file: Disk quota exceeded")
            def run(_command, **options):
                calls.append(("psql", options["input"]))
                if options["input"] == b"SELECT committed;":
                    return SimpleNamespace(returncode=0, stdout=b"t\n", stderr=b"")
                return done

            def fill(path):
                calls.append(("fill", path, (root / "applied").exists()))
                path.touch()
                return "EDQUOT"

            with patch("accept_s004_checks.checked", zfs), patch("accept_s004_checks.fill", fill), patch("subprocess.run", run), \
                    patch("sys.stdin", SimpleNamespace(buffer=io.BytesIO(sql))), \
                    patch("sys.stdout", SimpleNamespace(buffer=io.BytesIO())), \
                    patch("sys.stderr", SimpleNamespace(buffer=io.BytesIO())):
                code = psql_fault("psql", str(witness), "quota", ["-p", "50000", "-h", str(root), "-f", "-"])
            seen = json.loads(witness.read_text())
            self.assertEqual(code, 3)
            self.assertTrue(seen["refused_by_quota"] and seen["held_for_control"] and (root / "applied").exists())
            # Full before the runner is told to start the control, still full after it, then emptied.
            self.assertEqual([command[2] for command in calls if command[0] == "fill"], [False, True])
            self.assertEqual(seen["full_before_control"], {"write_error": "EDQUOT", "available_bytes": 0})
            steps = [call[1] if call[0] == "psql" else call[0] if call[0] == "fill" else
                     "sync" if "sync" in call else "quota" for call in calls
                     if call[0] in ("psql", "fill") or "sync" in call or "set" in call]
            self.assertEqual(steps, [b"SELECT committed;", b"CHECKPOINT;\n", "sync", "quota", sql,
                                     "fill", "fill", "quota"])
            self.assertEqual((root / "committed.txt").read_bytes(), b"t\n")
            self.assertFalse((root / "tyn_quota_fill").exists())
            self.assertEqual([command[-2] for command in calls if "set" in command],
                             [f"quota={5000 + 1024 * 1024}", "quota=900000"])

    def test_a_failed_peek_leaves_no_partial_copy_and_a_judged_copy_is_not_kept(self):
        with tempfile.TemporaryDirectory() as temporary:
            witness = Path(temporary) / "witness.json"
            witness.with_name("copy-wanted").touch()
            done = SimpleNamespace(returncode=1, stdout=b"0\n", stderr=b"")
            with patch("accept_s004_checks.clone_of", return_value=("tyn/c", None, None)), \
                    patch("accept_s004_checks.checked", return_value="1\n"), patch("time.sleep"), \
                    patch("subprocess.run", return_value=done), \
                    patch("sys.stdout", SimpleNamespace(buffer=io.BytesIO())), \
                    patch("sys.stderr", SimpleNamespace(buffer=io.BytesIO())):
                measured_read("psql", witness, [], b"")
            self.assertEqual([path.name for path in Path(temporary).glob("full.copy*")], [])
            copy, receipt = Path(temporary) / "full.copy", {}
            copy.write_bytes(b"abc")
            source = Path(temporary) / "source.copy"
            source.write_bytes(b"abc")
            drop_judged_copy(copy, receipt, source)
            self.assertFalse(copy.exists() or source.exists())
            self.assertEqual((receipt["full_copy"]["bytes"], receipt["full_copy"]["sha256"][:8]), (3, "ba7816bf"))

    def test_quota_verdict_needs_the_refusal_and_a_control_that_went_on(self):
        full = {"write_error": "EDQUOT", "available_bytes": 0}
        witness = {"refused_by_quota": True, "held_for_control": True,
                   "full_before_control": full, "full_after_control": full}
        for change, rejected, absent, errors, control, status in (
                ({}, True, True, "evidence read incomplete", True, "match"),
                ({"refused_by_quota": False}, False, True, "", True, "pending"),
                ({}, False, False, "evidence read incomplete", True, "mismatch"),
                ({}, True, True, "other", True, "unfinished"),
                ({"held_for_control": False}, True, True, "evidence read incomplete", True, "unfinished"),
                ({}, True, True, "evidence read incomplete", False, "mismatch"),
                ({"full_after_control": {"write_error": None}}, True, True, "evidence read incomplete", True, "pending")):
            receipt = {"faulted": {"exit_code": 4}}
            quota_result(receipt, {**witness, **change}, rejected, absent, errors, control)
            self.assertEqual(receipt["status"], status, (change, errors, control))

    def test_missing_publication_error_does_not_prove_warning(self):
        receipt = {"exit_code": 4}
        fault_result(receipt, {"complete_copy": False, "warning": False}, "publication", True, True, "evidence read incomplete")
        self.assertEqual(receipt["status"], "pending")

    def test_live_g04_requires_both_independent_table_and_committed_wal_counts(self):
        record = json.loads((ROOT / "fixtures/gcases/G04/expected.json").read_text())
        expected = record["transaction"]["expected"]
        trace = [[["update", [8, 0], [10, 0]], ["update", [10, 0], [8, 0]], ["update", [7, 0], [7, 1]],
                  ["update", [8, 0], [8, 3]], ["update", [8, 3], [8, 0]]]]
        from accept_s004 import fixture
        def frozen(step):
            if step == "S004":
                return {"application_transactions": {"expected": {"G04": trace}}}
            if step == "S005":
                return {"k_cases": {"G04": expected}}
            return fixture(step)
        with patch("test_accept_s004.fixture", side_effect=frozen):
            capture, verification, wal, _, _, initial, unaffected = synthetic("G04")
        receipt = {}
        check_g04(receipt, capture, verification, wal, OID, initial, unaffected, MANIFEST, record)
        self.assertEqual(receipt["status"], "match")
        self.assertEqual(receipt["verdict"], "UNKNOWN")
        check_g04(receipt, capture, verification, None, OID, initial, unaffected, MANIFEST, record)
        self.assertEqual(receipt["status"], "pending")
        bad_verify = verification.replace('"1"', '"2"', 1)
        check_g04(receipt, capture, bad_verify, wal, OID, initial, unaffected, MANIFEST, record)
        self.assertEqual(receipt["status"], "mismatch")

    def test_reducer_undo_retains_frame_facts_without_claiming_a_reduction(self):
        capture, verification, wal, traces, _, initial, unaffected = synthetic("K01")
        for name in ("keys", "differences", "touched", "unchanged_touched"):
            capture.pop(name)
        capture["reducer_status"] = "not_run"
        receipt = {}
        check_reducer_undo(receipt, capture, verification, wal, OID, initial, unaffected, MANIFEST, traces["K01"])
        self.assertEqual(receipt["status"], "match")
        self.assertTrue(receipt["decoded_frames_preserved"])
        check_reducer_undo(receipt, capture, verification, None, OID, initial, unaffected, MANIFEST, traces["K01"])
        self.assertEqual(receipt["status"], "pending")
        capture["keys"] = []
        check_reducer_undo(receipt, capture, verification, wal, OID, initial, unaffected, MANIFEST, traces["K01"])
        self.assertEqual(receipt["status"], "mismatch")

    def test_recovery_diagnosis_permits_the_committed_open_and_write_without_seal(self):
        from accept_s004 import full_trace
        capture, _, _, traces, _, initial, _ = synthetic("K01")
        expected, _, _ = full_trace(traces["K01"], initial)
        diagnostic = capture["frames"][:-3]
        self.assertTrue(compare_recovered_trace(diagnostic, capture["c0"], OID, expected))
        diagnostic[-2]["new"][1] = "2"
        self.assertFalse(compare_recovered_trace(diagnostic, capture["c0"], OID, expected))
        with self.assertRaises(ValueError):
            compare_recovered_trace(capture["frames"], capture["c0"], OID, expected)

    def test_component_samples_require_exact_workload_and_measured_counters(self):
        sample = {"workload": "repeat", "cpu": 3, "facts_verified": True, "changes": 1000000,
                  "touched": 1, "differences": 0, "unchanged_touched": 1, "elapsed_ns": 5_000_000_000,
                  "input_rss_bytes": 1024, "peak_rss_bytes": 2048, "incremental_peak_bytes": 1024}
        self.assertEqual(component_sample(json.dumps(sample), "repeat", 3)["changes_per_second"], 200000)
        for bad in ({"cpu": 4}, {"facts_verified": False}, {"touched": 2}, {"incremental_peak_bytes": 999}, {"elapsed_ns": 0}):
            with self.assertRaises(ValueError):
                component_sample(json.dumps({**sample, **bad}), "repeat", 3)

    def test_absolute_observation_interval_does_not_claim_a_relative_gate(self):
        self.assertEqual(observed_interval([200001] * 10, 200000, True)["observed_outcome"], "within")
        self.assertEqual(observed_interval([200001] * 10, 200000, False)["observed_outcome"], "outside")
        with self.assertRaises(ValueError):
            observed_interval([1] * 9, 200000, True)

    def test_prior_oracle_receipt_must_include_its_sealed_transcript(self):
        import hashlib
        from accept import seal
        with tempfile.TemporaryDirectory() as tmp:
            run_id = "b" * 32
            root = Path(tmp) / run_id
            root.mkdir()
            path = root / "cases.json"
            teardown = {}
            databases = []
            for n in range(1, 21):
                case = f"K{n:02}"
                teardown[case] = []
                for _ in range(2 if n in (16, 17) else 1):
                    database = f"tyn_oracle_{len(databases):012x}"
                    databases.append(database)
                    teardown[case].append({"status": "match", "database": database, "database_present": False,
                                           "roles_remaining": [], "processes_reaped": True, "errors": []})
            observed = {"tool": "tyn-oracle/1", "case": "all", "status": "match",
                        "cases": dict.fromkeys(teardown, "match"), "teardown": teardown}
            record = {"sha": "a" * 40, "host": "H1-S", "run_id": run_id,
                      "build": {"sha": "a" * 40, "profile": "release", "binary_sha256": "c" * 64},
                      "versions": {"versions_sha256": hashlib.sha256((ROOT / "versions.toml").read_bytes()).hexdigest()},
                      "stock_oracle": {**observed, "correct": 20, "false_passes": 0,
                                       "transcript_directory": f"/measured/tynbase/tests/results/S003/{run_id}/raw/stock-oracle"}}
            path.write_text(json.dumps(record))
            seal(root)
            # A summary copied and resealed by itself must never satisfy the stock gate.
            with self.assertRaises(ValueError):
                prior_stock_receipt(path, record["sha"], record["host"])
            transcript = root / "raw/stock-oracle"
            transcript.mkdir(parents=True)
            stdout, stderr = transcript / "stdout.log", transcript / "stderr.log"
            stdout.write_text(json.dumps(observed) + "\n")
            stderr.write_text("".join(f"check.py: scratch database {database}\n" for database in databases)
                              + "".join(f"check.py: k{n:02} match\n" for n in range(1, 21)))
            seal(root)
            valid = prior_stock_receipt(path, record["sha"], record["host"])
            self.assertEqual(valid["cases"], 20)
            self.assertEqual(set(valid["transcript_sha256"]), {"raw/stock-oracle/stdout.log", "raw/stock-oracle/stderr.log"})
            with self.assertRaises(ValueError):
                prior_stock_receipt(path, "c" * 40, record["host"])
            # A transcript modified after sealing, a missing file, and a different
            # transcript that was resealed with the summary cannot establish the gate.
            original = stderr.read_text()
            stderr.write_text(original + "modified\n")
            with self.assertRaises(ValueError):
                prior_stock_receipt(path, record["sha"], record["host"])
            stderr.unlink()
            with self.assertRaises(ValueError):
                prior_stock_receipt(path, record["sha"], record["host"])
            stderr.write_text(original)
            stdout.write_text(json.dumps({**observed, "case": "K01"}))
            seal(root)
            with self.assertRaises(ValueError):
                prior_stock_receipt(path, record["sha"], record["host"])
            stdout.write_text(json.dumps(observed))
            stderr.write_text(original.replace(databases[0], "tyn_oracle_ffffffffffff", 1))
            seal(root)
            with self.assertRaises(ValueError):
                prior_stock_receipt(path, record["sha"], record["host"])


if __name__ == "__main__":
    unittest.main()
