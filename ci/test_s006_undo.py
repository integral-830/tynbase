"""Pure tests for the S006 undo receipts and references. No SSH, server, build or database is started."""

import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import s006_cases as cases
import s006_undo as undo
from accept import seal
from accept_s004 import correctness_facts
from accept_s006 import sha
from s006_references import make
from test_s006_cases import FakeHost, fake_drive

PREVIOUS = "a" * 40
HEAD = "c" * 40
MANIFEST_C0 = "0/10"


class Host(FakeHost):
    def __init__(self, folder, remaining=(), slot=MANIFEST_C0, broken=()):
        super().__init__(folder)
        self.remaining, self.slot, self.broken = list(remaining), slot, set(broken)
        (folder / "run/host-facts.txt").write_text("facts\n")
        self.context["host_facts_sha256"] = sha(folder / "run/host-facts.txt")
        self.context["build"]["binary"] = "new/tynbase"

    def undo_call(self, host, operation, request, timeout=None):
        self.calls.append((operation,))
        if operation in self.broken:
            raise ValueError(f"measured {operation} did not finish")
        return {"_previous": {"binary": "old/tynbase", "binary_sha256": "1" * 64, "BM-01.c": "match"},
                "_c0": {"slot": self.slot, "manifest": MANIFEST_C0},
                "_leftovers": {"remaining": self.remaining},
                "_key_seed": {"seed": {}, "capture_mode": "key"}}[operation]


def graded(root, method, scenario, capture, execution):
    path = root / method / scenario / "report.json"
    path.parent.mkdir(parents=True)  # the real drive makes it
    path.write_text(json.dumps({"verdict": "PASS", "attempt": "f" * 32}))
    return path


def run(host, choice="log", start=None):
    fixture = lambda _host, operation, request, *_a, **_k: {"orders": {}} if operation == "_fixture" else {}
    started = [] if start is None else [patch.object(undo, "start_cell", start)]
    with patch.multiple(undo, on_host=host.undo_call, host_call=fixture, grade_case=graded,
                        remote=host.remote, start_cell=host.start, reclaim=lambda *_: None,
                        provision_trial=host.provision, drive=lambda *a: Path("truth.json"),
                        copy_report=lambda *_: None):
        for extra in started:
            extra.start()
        try:
            return undo.run(host.context, PREVIOUS, choice, ["drive"])
        finally:
            for extra in started:
                extra.stop()


class UndoTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.folder = Path(temporary.name)
        self.root = self.folder / "root"

    def host(self, **kwargs):
        host = Host(self.folder, **kwargs)
        host.remote = lambda request: (host, Path("/pg"))
        host.binaries = []

        class Cell:
            identity, port, socket = "9" * 32, 50123, Path("/tmp/x/socket")
            command_response = clean = lambda *a, **k: None

        def start(stack, context, *args):
            host.binaries.append(context["build"]["binary"])
            return Cell(), "dataset"

        host.start, host.provision = start, lambda *a, **k: None
        return host

    def receipt(self, name):
        path = self.root / "undo" / name / "receipt.json"
        return json.loads(path.read_text()) if path.is_file() else None

    def test_every_receipt_names_the_build_it_measured(self):
        host = self.host()
        done = run(host, "key")
        self.assertEqual({name: entry["status"] for name, entry in done["receipts"].items()},
                         dict.fromkeys(("BM-01.c", "fixture", "C0", "rollback", "key-seed"), "match"), done)
        self.assertEqual({case["status"] for case in done["cases"].values()}, {"graded"})
        self.assertEqual(host.binaries, ["old/tynbase"] * 2)
        for name in ("BM-01.c", "fixture", "C0", "rollback"):
            self.assertEqual((self.receipt(name)["sha"], self.receipt(name)["status"]), (PREVIOUS, "match"), name)
        self.assertEqual(self.receipt("key-seed")["sha"], HEAD)
        self.assertEqual(self.receipt("rollback")["remaining"], [])

    def test_leftovers_and_a_moved_start_position_are_mismatches(self):
        done = run(self.host(remaining=["tyn/workers/x"], slot="0/20"))
        self.assertEqual((done["receipts"]["rollback"]["status"], done["receipts"]["C0"]["status"]),
                         ("mismatch", "mismatch"))
        self.assertEqual(self.receipt("C0")["status"], "mismatch")

    def test_a_previous_build_that_cannot_open_the_seed_stays_pending_with_the_reason(self):
        def refuse(*_):
            raise RuntimeError("cell exited early")

        done = run(self.host(), start=refuse)
        for case in done["cases"].values():
            self.assertEqual(case["status"], "pending")
            self.assertIn("could not open the s006-log seed", case["reason"])
        self.assertEqual({done["receipts"][name]["status"] for name in ("fixture", "C0")}, {"pending"})
        self.assertIsNone(self.receipt("fixture"))

    def test_nothing_opened_means_nothing_was_rolled_back(self):
        def refuse(*_):
            raise RuntimeError("cell exited early")

        done = run(self.host(), start=refuse)
        self.assertEqual(done["receipts"]["rollback"]["status"], "pending")
        self.assertIn("nothing was rolled back", done["receipts"]["rollback"]["reason"])
        self.assertIsNone(self.receipt("rollback"))

    def test_leftovers_are_a_mismatch_even_when_nothing_opened(self):
        done = run(self.host(remaining=["tyn/workers/x"], broken={"_previous"}))
        self.assertEqual(done["receipts"]["rollback"]["status"], "mismatch")

    def test_a_failed_build_gives_no_previous_build_evidence(self):
        done = run(self.host(broken={"_previous"}))
        self.assertEqual(done["receipts"]["BM-01.c"]["status"], "pending")
        self.assertIsNone(self.receipt("BM-01.c"))
        self.assertEqual({case["status"] for case in done["cases"].values()}, {"pending"})


class ReferencesTest(unittest.TestCase):
    def test_the_s004_gates_are_packed_and_named(self):
        with tempfile.TemporaryDirectory() as temporary:
            folder = Path(temporary).resolve()
            root, result = folder / "root", folder / "s004"
            root.mkdir()
            result.mkdir()
            facts = folder / "facts.txt"
            facts.write_text("facts\n")
            (result / "cases.json").write_text(json.dumps(
                {"step": "S004", "sha": HEAD, "run_id": "1" * 32, "host_facts_sha256": sha(facts),
                 "conditions": {"G04_log": {"status": "match"}, "BM-01.c": {"status": "match"}}}))
            seal(result)
            references, gates = make(root, result / "cases.json", facts, HEAD, "log", PREVIOUS)
            self.assertEqual(gates, {"G04": "packed", "BM-01.c": "packed"})
            self.assertEqual(references, {"choice": "log", "previous_sha": PREVIOUS, "receipts": {
                f"gates/{name}": sha(root / "gates" / name / "receipt.json") for name in ("BM-01.c", "G04")}})
            facts.write_text("other\n")
            _, gates = make(folder / "root2", result / "cases.json", facts, HEAD, "log", None)
            self.assertIn("other host facts", gates["G04"])

    def test_a_correctness_only_result_made_with_the_facts_file_is_accepted(self):
        with tempfile.TemporaryDirectory() as temporary:
            folder = Path(temporary).resolve()
            result, facts = folder / "s004", folder / "facts.txt"
            result.mkdir()
            facts.write_bytes(b"cpus=4\r\nrehearsal\n")
            name = "correctness-only-4vcpu-30GiB"
            self.assertEqual(correctness_facts(name, None), f"{name}\n")
            recorded = correctness_facts(name, facts)
            self.assertEqual(recorded.encode(), facts.read_bytes())  # the rehearsal line stays
            (result / "cases.json").write_text(json.dumps(
                {"step": "S004", "host": name, "sha": HEAD, "run_id": "1" * 32,
                 "host_facts_sha256": hashlib.sha256(recorded.encode()).hexdigest(),
                 "conditions": {"G04_log": {"status": "match"}, "BM-01.c": {"status": "match"}}}))
            seal(result)
            (folder / "root").mkdir()
            _, gates = make(folder / "root", result / "cases.json", facts, HEAD, "log", None)
            self.assertEqual(gates, {"G04": "packed", "BM-01.c": "packed"})
            facts.write_text(" \n")
            with self.assertRaises(ValueError):
                correctness_facts(name, facts)


if __name__ == "__main__":
    unittest.main()
