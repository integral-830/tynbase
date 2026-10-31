"""Pure host-runner checks with synthetic capture receipts and command output."""

import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from accept import Stop
from accept_s003 import TIMINGS
from accept_s004 import (CASES, capture_case, check_case, fixture, full_trace, initial_rows, key_bytes,
                         observed_trace, step_status, supports_capture, wal_counts)

OID = 42
LOCATOR = "1663/901/42"
ATTEMPT = "a" * 32
MANIFEST = {"seed_id": "fixture", "manifest_digest": "b" * 64, "start_position": "0/10"}


def synthetic(label):
    """The expected records are frozen prep inputs, not results from product code."""
    initial = initial_rows(fixture("S002")["fixture"])
    traces = fixture("S004")["application_transactions"]["expected"]
    reduced = fixture("S005")["k_cases"]
    events, final, touched = full_trace(traces[label], initial)
    frames, wal = [], []
    prior = 0

    def record(manager, xid, address, desc):
        nonlocal prior
        wal.append(f"rmgr: {manager:<12} len (rec/tot): 54/54, tx: {xid:>10}, "
                   f"lsn: 0/{address:X}, prev 0/{prior:X}, desc: {desc}")
        prior = address

    def transaction(xid, end, changes, marker=False):
        frames.append({"kind": "begin", "xid": xid, "final_lsn": f"0/{end - 8:X}"})
        if marker:
            frames.append({"kind": "message", "transactional": True, "prefix": "tyn"})
        if changes:
            frames.append({"kind": "relation", "oid": OID, "schema": "public", "name": "orders",
                           "identity": "Full", "columns": [{"name": name, "type_oid": typ}
                           for name, typ in (("id", 20), ("status", 23), ("pad", 25))]})
        for index, (operation, *images) in enumerate(changes):
            event = {"kind": operation, "relation": OID}
            if operation != "insert":
                event["old"] = {"row": images[0]}
            if operation != "delete":
                event["new"] = images[-1]
            frames.append(event)
            record("Heap", xid, end - 48 + index * 8, f"{operation.upper()} test, flags: 0x00, blkref #0: rel {LOCATOR} fork main blk 1 FPW")
        record("Transaction", xid, end - 8, "COMMIT 2026-01-01")
        frames.append({"kind": "commit", "commit_lsn": f"0/{end - 8:X}", "end_lsn": f"0/{end:X}"})

    transaction(100, 0x80, [], True)
    for index, changes in enumerate(events, 1):
        transaction(100 + index, 0x80 + index * 0x80, changes)
    end = 0x80 + (len(events) + 1) * 0x80
    transaction(200, end, [], True)
    capture = {"format": "tyn-capture/1", "attempt": ATTEMPT, "script_status": "completed",
               "seed_id": MANIFEST["seed_id"], "manifest_digest": MANIFEST["manifest_digest"],
               "c0": "0/10", "seal_end": f"0/{end:X}", "frames": frames,
               "keys": [{"relation": OID, "key": key_bytes(key), "first": initial.get(key), "last": final.get(key)}
                        for key in touched], "wal_status": "captured",
               "wal_relations": [{"oid": OID, "locator": LOCATOR}]}
    for name in ("differences", "touched", "unchanged_touched"):
        capture[name] = [{"relation": OID, "key": key_bytes(key)} for key in reduced[label][name]]
    baseline = (6160381, "1" * 64)
    verification = json.dumps([final[key] for key in sorted(final, key=int)]) + f"\n{baseline[0]}\n{baseline[1]}\n"
    return capture, verification, "\n".join(wal), traces, reduced, initial, baseline


class Runner(unittest.TestCase):
    def check(self, label, capture, verification, wal, traces, reduced, initial, baseline):
        result = {"case": label}
        check_case(result, capture, verification, wal, OID, traces, reduced, initial, baseline, MANIFEST)
        return result

    def test_all_frozen_cases(self):
        for label in CASES:
            with self.subTest(case=label):
                self.assertEqual(self.check(label, *synthetic(label))["status"], "match")

    def test_wal_unavailable_stays_pending_and_wrong_images_fail(self):
        capture, verification, wal, *rest = synthetic("K12")
        self.assertEqual(self.check("K12", capture, verification, None, *rest)["status"], "pending")
        self.assertEqual(self.check("K12", capture, verification, "truncated", *rest)["status"], "pending")
        capture["touched"] = []
        self.assertEqual(self.check("K12", capture, verification, wal, *rest)["status"], "mismatch")
        capture["touched"] = [{"relation": OID, "key": key_bytes(key)} for key in ("7", "8", "10")]
        capture["keys"][0]["last"] = ["7", "1", "wrong pad"]
        self.assertEqual(self.check("K12", capture, verification, wal, *rest)["status"], "mismatch")

    def test_wal_counts_multi_insert_committed_subxid_aborted_savepoint(self):
        # Three changes under one committed XID, including a two-row multi-insert
        # in a committed subtransaction. The update under xid 12 was rolled back.
        lines = [
            ("Heap2", 11, 16, 0, f"MULTI_INSERT ntuples: 2, blkref #0: rel {LOCATOR} fork main blk 2 FPW"),
            ("Heap", 12, 24, 16, f"UPDATE off 1, blkref #0: rel {LOCATOR} fork main blk 2"),
            ("Transaction", 12, 32, 24, "ABORT 2026-01-01"),
            ("Heap", 10, 40, 32, f"HOT_UPDATE off 1, blkref #0: rel {LOCATOR} fork main blk 2"),
            ("Transaction", 10, 48, 40, "COMMIT 2026-01-01; subxacts: 11"),
        ]
        text = "\n".join(f"rmgr: {manager} len (rec/tot): 54/54, tx: {xid}, lsn: 0/{lsn:X}, prev 0/{prev:X}, desc: {desc}"
                         for manager, xid, lsn, prev, desc in lines)
        tx = [{"xid": 10, "commit": 48, "events": [["insert"], ["insert"], ["update"]]}]
        match, counts = wal_counts(text, LOCATOR, tx, "0/10")
        self.assertTrue(match)
        self.assertEqual(counts["full_page_images"], 1)
        self.assertEqual(counts["committed_row_counts"], {10: {"insert": 2, "update": 1}})
        self.assertFalse(wal_counts(text.replace("ntuples: 2", "ntuples: 3"), LOCATOR, tx, "0/10")[0])
        with self.assertRaises(ValueError):
            wal_counts(text.replace("subxacts: 11", "subxacts: 13"), LOCATOR, tx, "0/10")
        with self.assertRaises(ValueError):
            wal_counts(text.replace("ABORT", "ASSIGNMENT"), LOCATOR, tx, "0/10")
        with self.assertRaises(ValueError):
            wal_counts(text.replace("prev 0/18", "prev 0/10"), LOCATOR, tx, "0/10")

    def test_incomplete_boundary_and_pending_step(self):
        capture, *_ = synthetic("K01")
        capture["frames"].pop()
        with self.assertRaises(ValueError):
            observed_trace(capture, OID)
        cases = [{"status": "match"} for _ in CASES]
        self.assertEqual(step_status(cases, ["quota"]), "inconclusive")
        self.assertEqual(step_status(cases[:-1], []), "inconclusive")
        cases[0]["status"] = "pending"
        self.assertEqual(step_status(cases, []), "inconclusive")

    def test_missing_cli_and_fake_command_fault_receipt(self):
        binary, script, verify = map(Path, ("tynbase", "k13.sql", "verify.sql"))
        with patch("accept_s004.run_command", return_value=(2, "", "usage: tynbase cell run")):
            self.assertFalse(supports_capture(binary))
        with patch("accept_s004.run_command", return_value=(2, "", "usage: tynbase cell capture --seed <id>")):
            self.assertTrue(supports_capture(binary))
        capture, verification, wal, *_ = synthetic("K13")
        capture["script_status"] = "client_timeout"
        timings = dict.fromkeys(TIMINGS, 1)
        output = json.dumps({"event": "ready", "attempt": ATTEMPT, "port": 54321}) + "\n" + json.dumps({"attempt": ATTEMPT, **timings})
        options = SimpleNamespace(seed="dev", database="tyn_orders", pg_bin="/pg/bin")
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            binary = directory / "tynbase"
            evidence = directory / "evidence"
            evidence.mkdir(mode=0o700)
            (directory / "attempt").write_text(f"{ATTEMPT}\ntyn/workers/{ATTEMPT}\n")
            (directory / "verify.log").write_text(verification)
            (evidence / "wal.txt").write_text(wal)
            (evidence / "capture.json").write_text(json.dumps(capture))
            with (patch("accept_s004.run_command", return_value=(0, output, "")) as command,
                  patch("accept_s004.attempt_path", return_value=directory),
                  patch("accept_s004.checked", return_value="tyn/workers\n")):
                receipt = {}
                observed, *_ = capture_case(binary, options, script, verify, True, receipt, set())
                self.assertEqual(observed["script_status"], "client_timeout")
                self.assertEqual(command.call_args.args[0][-2:], ["--timeout-ms", "5000"])
                self.assertFalse(receipt["cleanup"]["dataset_present"])
                with self.assertRaises(ValueError):
                    capture_case(binary, options, script, verify, False, {}, set())

    def test_timeout_and_malformed_json_keep_the_exact_recovery_receipt(self):
        options = SimpleNamespace(seed="dev", database="tyn_orders", pg_bin="/pg/bin")
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            binary = directory / "tynbase"
            dataset = f"tyn/workers/{ATTEMPT}"
            (directory / "attempt").write_text(f"{ATTEMPT}\n{dataset}\n")
            stderr = f"attempt {ATTEMPT} dataset {dataset} (/tmp/tyn-cell-{ATTEMPT}/attempt)\n"
            with (patch("accept_s004.run_command", return_value=(4, "{bad JSON", stderr)),
                  patch("accept_s004.attempt_path", return_value=directory),
                  patch("accept_s004.checked", return_value=f"tyn/workers\n{dataset}\n")):
                receipt = {}
                with self.assertRaisesRegex(Stop, "cleanup requires"):
                    capture_case(binary, options, Path("k01.sql"), Path("verify.sql"), False, receipt, set())
                self.assertEqual(receipt["attempt"], ATTEMPT)
                self.assertEqual(receipt["recovery"]["dataset"], dataset)
                self.assertEqual(receipt["recovery"]["status"], "required")
                self.assertTrue(receipt["cleanup"]["dataset_present"])
            with (patch("accept_s004.run_command", return_value=(4, "{bad JSON", stderr)),
                  patch("accept_s004.attempt_path", side_effect=ValueError("record inaccessible"))):
                receipt = {}
                with self.assertRaises(Stop):
                    capture_case(binary, options, Path("k01.sql"), Path("verify.sql"), False, receipt, set())
                self.assertEqual(receipt["attempt"], ATTEMPT)
                self.assertEqual(receipt["recovery"]["dataset"], dataset)
                self.assertEqual(receipt["recovery"]["status"], "required")


    def test_conflicting_identity_keeps_manual_recovery_when_one_clone_is_absent(self):
        options = SimpleNamespace(seed="dev", database="tyn_orders", pg_bin="/pg/bin")
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            dataset = f"tyn/workers/{ATTEMPT}"
            (directory / "attempt").write_text(f"{ATTEMPT}\n{dataset}\n")
            stdout = json.dumps({"event": "ready", "attempt": "b" * 32, "port": 54321})
            stderr = f"attempt {ATTEMPT} dataset {dataset} (/tmp/tyn-cell-{ATTEMPT}/attempt)\n"
            with (patch("accept_s004.run_command", return_value=(4, stdout, stderr)),
                  patch("accept_s004.attempt_path", return_value=directory),
                  patch("accept_s004.checked", return_value="tyn/workers\n")):
                receipt = {}
                with self.assertRaisesRegex(Stop, "cleanup requires"):
                    capture_case(directory / "tynbase", options, Path("k01.sql"), Path("verify.sql"),
                                 False, receipt, set())
                self.assertEqual(receipt["attempt"], ATTEMPT)
                self.assertFalse(receipt["cleanup"]["dataset_present"])
                self.assertTrue(receipt["recovery"]["identity_conflict"])
                self.assertEqual(receipt["recovery"]["status"], "required")
                self.assertIn("guarded teardown", receipt["recovery"]["action"])


if __name__ == "__main__":
    unittest.main()
