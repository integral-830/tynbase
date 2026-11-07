"""Pure checks for S006 host receipt producers."""

import json
import tempfile
import unittest
from hashlib import sha256
from pathlib import Path

from s006_host import Pending, bound_capture, case_policy, grade_capture, grade_case, pack_run, provision_trial, report_case, same_identity, sha, validate_case, grade_ncase, ncase_policy


def sealed(root, result, artifacts=None):
    root.mkdir()
    result_path = root / "result.json"
    result_path.write_text(json.dumps(result))
    paths = [result_path]
    for name, content in (artifacts or {}).items():
        path = root / name
        path.write_text(content)
        paths.append(path)
    (root / "SHA256SUMS").write_text("".join(f"{sha(path)}  {path.name}\n" for path in paths))
    return result_path


def provision(path, native, mode="log", epoch=123456800):
    dataset = f"tyn/workers/{native}"
    path.write_text(json.dumps({
        "format": "tyn-s006-provision/1", "event": "ready", "mode": mode,
        "attempt": native, "dataset": dataset, "seed_manifest_digest": "b" * 64,
        "identity": {"system_identifier": 9223372036854775825, "database": "test_orders",
                     "data_directory": f"/mnt/tyn-workers/{native}/data", "server_start_us": epoch},
    }))


def bind(capture, attempt, mode="log"):
    capture.with_name("report-binding.json").write_text(json.dumps(
        {"format": "tyn-s006-report-binding/1", "attempt": attempt, "mode": mode, "report_sha256": sha(capture)}))


def encoded(value):
    raw = str(value).encode()
    return ((23).to_bytes(4, "big") + len(raw).to_bytes(4, "big") + raw).hex()


def bounded(frames):
    def boundary(emit, commit, end):
        return [{"kind": "begin", "final_lsn": commit},
                {"kind": "message", "prefix": "tyn", "transactional": True, "lsn": emit},
                {"kind": "commit", "commit_lsn": commit, "end_lsn": end}]
    return boundary("0/1", "0/2", "0/3") + frames + boundary("0/4", "0/5", "0/6")


class HostReceipts(unittest.TestCase):
    def test_trials_index_preserves_native_bindings_for_sibling_clones(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            marker = root / "measurement.json"
            provision(marker, "c" * 32)
            first = provision_trial(root, "log", "K01", "1" * 32, marker)
            self.assertEqual(provision_trial(root, "log", "K01", "1" * 32, marker), first)
            with self.assertRaisesRegex(ValueError, "more than one"):
                provision_trial(root, "log", "K02", "2" * 32, marker)
            provision(marker, "d" * 32, epoch=123456900)
            second = provision_trial(root, "log", "K02", "2" * 32, marker)
            trials = json.loads((root / "trials.json").read_text())
            self.assertEqual(trials["log/K01"], trials["log/K02"])
            self.assertEqual(trials["log/K01"], {"system_identifier": 9223372036854775825, "database": "test_orders"})
            self.assertNotEqual(json.loads(first.read_text())["capture_attempt"],
                                json.loads(second.read_text())["capture_attempt"])

    def test_witness_cases_get_their_own_provision_markers(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            marker = root / "measurement.json"
            for case, native in (("K05-witness", "c" * 32), ("K11-witness", "d" * 32)):
                provision(marker, native)
                saved = provision_trial(root, "log", case, None, marker)
                self.assertEqual(json.loads(saved.read_text())["scenario"], case)

    def test_grade_projects_committed_g10_after_images_from_actual_frames(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            marker = root / "measurement.json"
            native, attempt = "c" * 32, "d" * 32
            provision(marker, native)
            provision_trial(root, "log", "G10", attempt, marker)
            capture = root / "capture.json"
            capture.write_text(json.dumps({
                "format": "tyn-capture/1", "attempt": native, "manifest_digest": "b" * 64,
                "script_status": "completed", "agent_sessions_gone_at_seal": True, "prepared_empty_at_seal": True,
                "c0": "0/1", "seal_end": "0/6", "keys": [], "differences": [],
                "touched": [{"relation": 7123, "key": encoded(43)}],
                "frames": bounded([
                    {"kind": "relation", "oid": 7123, "schema": "public", "name": "g10_orders",
                     "columns": [{"name": "value"}, {"name": "id"}]},
                    {"kind": "begin"}, {"kind": "update", "relation": 7123, "new": ["130", "43"]},
                    {"kind": "commit"},
                    {"kind": "begin"}, {"kind": "update", "relation": 7123, "new": ["27", "43"]},
                    {"kind": "commit"},
                ]),
            }))
            bind(capture, native)
            (root / "log/G10").mkdir(parents=True, exist_ok=True)
            execution = root / "execution.json"
            execution.write_text(json.dumps({
                "format": "tyn-s006-truth/1", "method": "log", "scenario": "G10", "attempt": attempt,
                "live_identity": json.loads(marker.read_text())["identity"],
            }))
            report = json.loads(grade_case(root, "log", "G10", capture, execution).read_text())
            self.assertEqual(report["touched"], ["43"])
            self.assertEqual(report["events"], [["43", 130], ["43", 27]])
            self.assertEqual((report["verdict"], report["attempt"]), (None, attempt))

    def test_grade_ignores_a_changed_capture(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            marker = root / "measurement.json"
            native, attempt = "c" * 32, "d" * 32
            provision(marker, native, mode="key")
            provision_trial(root, "key", "P-replica", attempt, marker)
            capture = root / "capture.json"
            capture.write_text(json.dumps({
                "format": "tyn-rival-facts/1", "mode": "key", "capture_status": "complete",
                "keys": [], "differences": [], "relations": [{"oid": 4501, "schema": "shop", "name": "order"}, {
                    "oid": 4502, "schema": "shop", "name": "item"}],
                "touched": [{"relation": 4501, "encoded": encoded(42)}],
            }))
            bind(capture, native, "key")
            (root / "key/P-replica").mkdir(parents=True, exist_ok=True)
            execution = root / "execution.json"
            execution.write_text(json.dumps({
                "format": "tyn-s006-truth/1", "method": "key", "scenario": "P-replica", "attempt": attempt,
                "live_identity": json.loads(marker.read_text())["identity"],
            }))
            original = capture.read_bytes()
            capture.write_bytes(original + b"\n")
            saved = grade_case(root, "key", "P-replica", capture, execution)
            missing = json.loads(saved.read_text())
            self.assertEqual((missing["touched"], missing["verdict"]), (None, None))
            for name in ("report.json", "report-source.json"):
                (saved.parent / name).unlink()
            capture.write_bytes(original)
            report = json.loads(grade_case(root, "key", "P-replica", capture, execution).read_text())
            self.assertEqual((report["touched"], report["verdict"]), (["42"], None))

    def test_report_never_takes_a_capture_methods_verdict_from_a_result_file(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            outcome = sealed(root / "run", {"verdict": "PASS"})
            for method in ("log", "key", "append", "summary"):
                for scenario in ("N17", "N21-cascade", "N21-double_set_null", "N22", "N23", "G09-large_key",
                                 "G09-role_parity", "G10", "P-replica", "P-function"):
                    with self.assertRaisesRegex(Pending, "only from grade"):
                        report_case(root, method, scenario, outcome)
            self.assertEqual(list(root.rglob("report.json")), [])

    def test_grade_gives_no_verdict_for_a_case_without_a_capture(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            marker = root / "measurement.json"
            attempt = "d" * 32
            provision(marker, "c" * 32, mode="key")
            provision_trial(root, "key", "P-uncovered", attempt, marker)
            (root / "key/P-uncovered").mkdir(parents=True, exist_ok=True)
            execution = root / "execution.json"
            execution.write_text(json.dumps({
                "format": "tyn-s006-truth/1", "method": "key", "scenario": "P-uncovered", "attempt": attempt,
                "live_identity": json.loads(marker.read_text())["identity"],
            }))
            saved = grade_case(root, "key", "P-uncovered", root / "absent.json", execution)
            self.assertIsNone(json.loads(saved.read_text())["verdict"])

    def test_named_case_rule_checks_tables_keys_and_the_end_state(self):
        columns = [{"name": "id", "type_oid": 23}, {"name": "value", "type_oid": 23}]
        relations = [{"oid": 1, "schema": "public", "name": "n23_orders", "columns": columns},
                     {"oid": 2, "schema": "public", "name": "other", "columns": columns}]
        allowed, goal = {"public.n23_orders": ["7"]}, {"public.n23_orders": {"7": {"value": ["int4:0", "int4:1"]}}}
        def capture(*facts):
            keys = [{"key": {"relation": oid, "encoded": encoded(key)}, "first": first, "last": last}
                    for oid, key, first, last in facts]
            rows = [fact["key"] for fact in keys]
            return {"format": "tyn-rival-facts/1", "capture_status": "complete", "relations": relations,
                    "keys": keys, "touched": rows,
                    "differences": [fact["key"] for fact in keys if fact["first"] != fact["last"]]}
        good = (1, 7, ["7", "0"], ["7", "1"])
        self.assertEqual(grade_ncase(capture(good), allowed, goal), ("PASS", None))
        self.assertEqual(grade_ncase(capture((1, 7, ["7", "0"], ["7", "2"])), allowed, goal), ("FAIL", "goal_not_met"))
        self.assertEqual(grade_ncase(capture((1, 7, ["7", "0"], None)), allowed, goal), ("FAIL", "goal_not_met"))
        self.assertEqual(grade_ncase(capture(good, (2, 7, None, ["7", "1"])), allowed, goal),
                         ("FAIL", "key_not_allowed"))
        self.assertEqual(grade_ncase({"capture_status": "incomplete", "format": "tyn-rival-facts/1"}, allowed, goal),
                         (None, None))
        absent = {"public.n23_orders": {"7": "absent"}}
        self.assertEqual(grade_ncase(capture((1, 7, ["7", "0"], None)), allowed, absent), ("PASS", None))
        self.assertEqual(ncase_policy("N21-cascade")[1], {"n21.orders": ["7"]})
        self.assertEqual(ncase_policy("N22")[1], {"public.orders": ["7"]})

    def test_grade_lists_n21_keys_per_table(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            marker = root / "measurement.json"
            native, attempt = "c" * 32, "d" * 32
            provision(marker, native, mode="key")
            provision_trial(root, "key", "N21-cascade", attempt, marker)
            columns = [{"name": "id", "type_oid": 23}]
            rows = [{"relation": 1, "encoded": encoded(5)}, {"relation": 2, "encoded": encoded(61)},
                    {"relation": 2, "encoded": encoded(62)}]
            capture = root / "capture.json"
            capture.write_text(json.dumps({
                "format": "tyn-rival-facts/1", "mode": "key", "capture_status": "complete",
                "relations": [{"oid": 1, "schema": "shop", "name": "parent", "columns": columns},
                              {"oid": 2, "schema": "shop", "name": "child", "columns": columns}],
                "keys": [{"key": row, "first": ["1"], "last": None} for row in rows],
                "touched": rows, "differences": rows,
            }))
            bind(capture, native, "key")
            (root / "key/N21-cascade").mkdir(parents=True, exist_ok=True)
            execution = root / "execution.json"
            execution.write_text(json.dumps({
                "format": "tyn-s006-truth/1", "method": "key", "scenario": "N21-cascade", "attempt": attempt,
                "live_identity": json.loads(marker.read_text())["identity"],
                "script_sha256": ncase_policy("N21-cascade")[0],
            }))
            report = json.loads(grade_case(root, "key", "N21-cascade", capture, execution).read_text())
            self.assertEqual(report["touched"], {"shop.parent": ["5"], "shop.child": ["61", "62"]})
            self.assertEqual((report["verdict"], report["reason"]), ("FAIL", "key_not_allowed"))

    def test_grade_reads_trigger_gap_from_the_bound_incomplete_capture(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            marker = root / "measurement.json"
            native, attempt = "c" * 32, "d" * 32
            provision(marker, native, mode="key")
            provision_trial(root, "key", "N17", attempt, marker)
            (root / "key/N17").mkdir(parents=True)
            execution = root / "key/N17/truth.json"
            execution.write_text(json.dumps({"format": "tyn-s006-truth/1", "method": "key", "scenario": "N17",
                                             "attempt": attempt, "live_identity": json.loads(marker.read_text())["identity"]}))
            capture = root / "report.json"
            capture.write_text(json.dumps({"format": "tyn-rival-facts/1", "mode": "key",
                                           "capture_status": "incomplete", "reason": "trigger_gap"}))
            bind(capture, native, "key")
            report = json.loads(grade_case(root, "key", "N17", capture, execution).read_text())
            self.assertEqual((report["verdict"], report["reason"]), ("UNKNOWN", "trigger_gap"))

    def test_rowbranch_has_its_k11_witness(self):
        validate_case("rowbranch", "K11-witness")

    def test_only_authoritative_completed_gate_records_are_packaged(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            facts = root / "host-facts.txt"
            facts.write_text("observed host\n")
            head = "c" * 40
            common = {"gate": "BM-04.a", "run_id": "window_1", "sha": head, "host_facts_sha256": sha(facts),
                      "artifacts": {"raw.json": "0" * 64}}
            pending = sealed(root / "pending", {**common, "status": "pending"}, {"raw.json": "{}"})
            with self.assertRaisesRegex(Pending, "no completed gate"):
                pack_run(root, "gates", "BM-04.a", pending, facts, head)
            self.assertFalse((root / "gates/BM-04.a/receipt.json").exists())
            raw = b'{"sample_ns": 800}\n'
            observed = {key: value for key, value in common.items() if key != "host_facts_sha256"}
            actual = sealed(root / "complete", {**observed, "status": "mismatch",
                            "artifacts": {"raw.json": sha256(raw).hexdigest()}},
                            {"raw.json": raw.decode(), "host-facts.txt": facts.read_text()})
            with self.assertRaisesRegex(ValueError, "another gate"):
                pack_run(root, "gates", "G04", actual, facts, head)
            path, digest = pack_run(root, "gates", "BM-04.a", actual, facts, head)
            self.assertEqual(digest, sha(actual))
            receipt = json.loads(path.read_text())
            self.assertEqual(receipt["status"], "mismatch")
            self.assertEqual((receipt["gate"], receipt["attempt"]), ("BM-04.a", "window_1"))
            self.assertEqual(receipt["artifacts"]["authoritative.json"], digest)
            self.assertEqual((path.parent / "raw/raw.json").read_bytes(), raw)
            self.assertEqual(pack_run(root, "gates", "BM-04.a", actual, facts, head)[0], path)
            actual.write_text("{}")
            with self.assertRaisesRegex(ValueError, "checksum"):
                pack_run(root, "gates", "BM-04.a", actual, facts, head)

    def test_rollback_proof_is_bound_to_method_and_preserves_leftovers(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            facts = root / "host-facts.txt"
            facts.write_text("observed host\n")
            head = "c" * 40
            result = sealed(root / "run", {"check": "rollback", "status": "mismatch", "run_id": "window_7",
                            "sha": head, "host_facts_sha256": sha(facts),
                            "choice": "key", "remaining": ["owned-worker"]})
            with self.assertRaisesRegex(ValueError, "selected method"):
                pack_run(root, "undo", "rollback", result, facts, head, choice="log")
            path, _ = pack_run(root, "undo", "rollback", result, facts, head, choice="key")
            observed = json.loads(path.read_text())
            self.assertEqual((observed["status"], observed["choice"], observed["remaining"]),
                             ("mismatch", "key", ["owned-worker"]))


    def test_minimal_rule_checks_allowed_keys_then_the_goal(self):
        goal = {"7": ["int4:0", "int4:1"]}
        columns = [{"name": "id", "type_oid": 20}, {"name": "status", "type_oid": 23}, {"name": "pad", "type_oid": 25}]
        relation = {"oid": 42, "schema": "public", "name": "orders", "columns": columns}
        for mode in ("log", "key"):
            with self.subTest(mode=mode):
                def capture_of(number, first, last):
                    key = {"relation": 42, ("key" if mode == "log" else "encoded"): encoded(number)}
                    fact = {"first": first, "last": last}
                    changed = [] if first == last else [key]
                    capture = {"touched": [key], "differences": changed}
                    if mode == "log":
                        capture.update(format="tyn-capture/1", frames=bounded([{"kind": "relation", **relation}]),
                                       script_status="completed", agent_sessions_gone_at_seal=True,
                                       prepared_empty_at_seal=True, c0="0/1", seal_end="0/6",
                                       keys=[{**key, **fact}])
                    else:
                        capture.update(format="tyn-rival-facts/1", capture_status="complete",
                                       relations=[relation], keys=[{"key": key, **fact}])
                    return capture

                met = capture_of(7, ["7", "0", "p"], ["7", "1", "p"])
                self.assertEqual(grade_capture(met, {"7"}, goal), ("PASS", None, ["7"]))
                self.assertEqual(grade_capture(met, {"10"}, goal), ("FAIL", "key_not_allowed", ["7"]))
                for last in (["7", "2", "p"], ["7", "1", "q"], ["7", None, "p"], None, ["7", "0", "p"]):
                    observed = grade_capture(capture_of(7, ["7", "0", "p"], last), {"7"}, goal)
                    self.assertEqual(observed, ("FAIL", "goal_not_met", ["7"]))
                self.assertEqual(grade_capture({**met, "keys": [], "touched": [], "differences": []}, {"7"}, goal),
                                 ("FAIL", "goal_not_met", []))
                unread = capture_of(7, ["old"], ["new"])
                self.assertEqual(grade_capture(unread, {"7"}, goal), ("UNKNOWN", None, None))
                self.assertEqual(grade_capture({**met, "touched": []}, {"7"}, goal), ("UNKNOWN", None, None))
                if mode == "log":
                    timed = {**met, "script_status": "client_timeout"}
                    self.assertEqual(grade_capture(timed, {"7"}, goal), ("PASS", None, ["7"]))
                    open_session = {**timed, "agent_sessions_gone_at_seal": False}
                    self.assertEqual(grade_capture(open_session, {"7"}, goal), ("UNKNOWN", None, None))

    def test_grade_binds_the_actual_script_attempt_and_committed_capture(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            marker = root / "measurement.json"
            native, attempt = "c" * 32, "d" * 32
            provision(marker, native)
            case = root / "log/K01"
            provision_trial(root, "log", "K01", None, marker)
            self.assertFalse(case.exists())
            case.mkdir(parents=True)
            script, allowed, _ = case_policy("K01")
            execution = case / "truth.json"
            live = json.loads(marker.read_text())["identity"]
            self.assertTrue(same_identity(live, {**live, "system_identifier": str(live["system_identifier"])}))
            execution.write_text(json.dumps({"format": "tyn-s006-truth/1", "method": "log", "scenario": "K01",
                                             "attempt": attempt, "script_sha256": script,
                                             "live_identity": live}))
            provision_trial(root, "log", "K01", attempt, marker)
            key = {"relation": 42, "key": encoded(next(iter(allowed)))}
            capture = root / "report.json"
            capture.write_text(json.dumps({"format": "tyn-capture/1", "attempt": native, "manifest_digest": "b" * 64,
                                           "frames": bounded([{"kind": "relation", "oid": 42, "schema": "public", "name": "orders",
                                                              "columns": [{"name": "id", "type_oid": 20},
                                                                          {"name": "status", "type_oid": 23},
                                                                          {"name": "pad", "type_oid": 25}]}]),
                                           "script_status": "completed", "agent_sessions_gone_at_seal": True,
                                           "prepared_empty_at_seal": True, "c0": "0/1", "seal_end": "0/6",
                                           "keys": [{**key, "first": ["7", "0", "p"], "last": ["7", "1", "p"]}],
                                           "touched": [key], "differences": [key]}))
            # A report published by another attempt, left beside this marker, must not grade.
            bind(capture, "e" * 32)
            record = json.loads((root / "provisions/log/K01.json").read_text())
            with self.assertRaisesRegex(ValueError, "not published by this measured attempt"):
                bound_capture(record, capture)
            capture.with_name("report-binding.json").unlink()
            with self.assertRaisesRegex(Pending, "report-binding.json"):
                bound_capture(record, capture)
            bind(capture, native)
            report = json.loads(grade_case(root, "log", "K01", capture, execution).read_text())
            self.assertEqual(report["verdict"], "PASS")
            self.assertEqual(report["touched"], list(allowed))
            self.assertEqual((case / "raw-capture.json").read_bytes(), capture.read_bytes())

    def test_wrong_sibling_execution_cannot_return_pass(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            marker = root / "measurement.json"
            native, attempt = "c" * 32, "d" * 32
            provision(marker, native)
            provision_trial(root, "log", "K01", None, marker)
            case = root / "log/K01"
            case.mkdir(parents=True)
            identity = json.loads(marker.read_text())["identity"]
            script, _, _ = case_policy("K01")
            execution = case / "truth.json"
            execution.write_text(json.dumps({"format": "tyn-s006-truth/1", "method": "log", "scenario": "K01",
                                             "attempt": attempt, "script_sha256": script,
                                             "live_identity": {**identity, "server_start_us": 99}}))
            capture = root / "report.json"
            capture.write_text(json.dumps({"format": "tyn-capture/1", "attempt": native, "manifest_digest": "b" * 64,
                                           "frames": bounded([]), "script_status": "completed",
                                           "agent_sessions_gone_at_seal": True, "prepared_empty_at_seal": True,
                                           "c0": "0/1", "seal_end": "0/6", "keys": [], "touched": [], "differences": []}))
            report = json.loads(grade_case(root, "log", "K01", capture, execution).read_text())
            self.assertEqual(report["verdict"], "UNKNOWN")

    def test_nested_gate_uses_only_its_actual_status_and_sealed_source(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            facts = root / "host-facts.txt"
            facts.write_text("observed host")
            head = "c" * 40
            source = sealed(root / "source", {"step": "S004", "status": "inconclusive", "run_id": "run",
                            "sha": head, "host_facts_sha256": sha(facts),
                            "conditions": {"G04_log": {"status": "match", "sample": "observed"},
                                           "BM-01.c": {"status": "pending"}}}, {"trace.log": "observed"})
            path, _ = pack_run(root, "gates", "G04", source, facts, head)
            self.assertEqual(json.loads(path.read_text())["status"], "match")
            with self.assertRaises(Pending):
                pack_run(root, "gates", "BM-01.c", source, facts, head)


    def test_undo_budget_uses_exact_previous_run_and_empty_rollback_needs_evidence(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            facts = root / "host-facts.txt"
            facts.write_text("observed host")
            head = "c" * 40
            common = {"status": "match", "run_id": "run", "sha": head, "host_facts_sha256": sha(facts)}
            result = sealed(root / "timing", {**common, "benchmark": "BM-04.a", "samples": [{"ns": 100}]})
            path, _ = pack_run(root, "undo", "BM-04.a", result, facts, head, choice="log")
            self.assertEqual(json.loads(path.read_text())["choice"], "log")
            rollback = sealed(root / "rollback", {**common, "check": "rollback", "choice": "log", "remaining": []})
            with self.assertRaises(Pending):
                pack_run(root, "undo", "rollback", rollback, facts, head, choice="log")
