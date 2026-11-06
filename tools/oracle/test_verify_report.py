"""The report verifier on fabricated requests and a fabricated clone. No server."""
import hashlib
import json
import pathlib
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).parent))
import verify_report as v  # noqa: E402

ATTEMPT, SEED = "a" * 32, 11
IDENTITY = {"system_identifier": 1, "database": "d", "data_directory": "/c", "server_start_us": 2}
SCRIPT = "\\set key random(7, 8)\nBEGIN;\nUPDATE public.orders SET status = 1 WHERE id = :key;\nEND;\n"


def sha(data):
    return hashlib.sha256(data).hexdigest()


def row(key, status=None):
    return [str(key), v.expected_status(SEED, key) if status is None else status, f"pad{key}"]


def line(fields):
    return "\t".join("\\N" if field is None else field for field in fields)


class Verify(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = pathlib.Path(folder.name) / ATTEMPT
        self.folder.mkdir()
        self.before = [row(key) for key in (6, 7, 8)]
        # Key 7 changed, key 8 written back to its own value: both have a new xmin.
        self.sealed = [("90", row(6)), ("100", row(7, "1")), ("101", row(8))]
        self.counts = {"n_tup_ins": 0, "n_tup_del": 0}
        self.identity, self.busy = dict(IDENTITY), 0

    def key(self, number):
        return {"relation": 5, "key": v.encode_key(20, str(number))}

    def report(self):
        return {"format": "tyn-capture/1", "attempt": ATTEMPT, "seed_id": "s", "manifest_digest": "m",
                "script_status": "completed", "agent_sessions_gone_at_seal": True, "prepared_empty_at_seal": True,
                "keys": [{**self.key(7), "first": row(7), "last": row(7, "1")},
                         {**self.key(8), "first": row(8), "last": row(8)}],
                "touched": [self.key(7), self.key(8)], "differences": [self.key(7)],
                "unchanged_touched": [self.key(8)]}

    def connect(self, connection):
        def query(sql):
            if "pg_control_system" in sql:
                return [json.dumps(self.identity)]
            if "pg_prepared_xacts" in sql:
                return [str(self.busy)]
            if "n_tup_ins" in sql:
                return [json.dumps(self.counts)]
            if "pg_attribute" in sql:
                return [json.dumps({"oid": 5, "columns": [["id", 20], ["status", 23], ["pad", 25]]})]
            return [line([xmin, *fields]) for xmin, fields in self.sealed]
        return query

    def run_verify(self, report=None, script=SCRIPT, **changes):
        (self.folder / "oracle.json").unlink(missing_ok=True)
        raw = json.dumps(report or self.report()).encode()
        before = "".join(line(fields) + "\n" for fields in self.before).encode()
        (self.folder / "report.json").write_bytes(raw)
        (self.folder / "work.sql").write_text(script)
        (self.folder / "before.copy").write_bytes(before)
        request = {
            "run_id": "r", "attempt": ATTEMPT, "report_sha256": sha(raw), "mode": "log", "sha": "c" * 40,
            "host_facts_sha256": "h", "profile": "P1", "case": None, "fixture_seed": SEED,
            "rows": {"orders": 3}, "seed": {"seed_id": "s", "manifest_digest": "m"},
            "scripts": [{"path": "work.sql", "sha256": sha(script.encode())}],
            "policy": {"orders": {"allowed_ids": [[7, 8]]}},
            "clone_start": {"next_xid": "100", "tables": {"public.orders": {"n_tup_ins": 0, "n_tup_del": 0}}},
            "before_export": {"orders": {"path": "before.copy", "sha256": sha(before), "rows": 3}},
            "connection": {"user": "tyn_verifier", "live_identity": IDENTITY}, **changes}
        (self.folder / "request.json").write_text(json.dumps(request))
        return v.verify(self.folder, self.connect)

    def test_true_report_matches_and_is_bound(self):
        self.assertEqual(self.run_verify(), "match")
        answer = json.loads((self.folder / "oracle.json").read_text())
        self.assertEqual((answer["format"], answer["status"], answer["attempt"]), (v.FORMAT, "match", ATTEMPT))
        for name, digest in answer["artifacts"].items():
            self.assertEqual(sha((self.folder / name).read_bytes()), digest)

    def test_a_report_that_contradicts_the_clone(self):
        lost = self.report()
        for name in ("touched", "unchanged_touched", "keys"):
            lost[name] = lost[name][:1] if name != "unchanged_touched" else []
        wrong = self.report()
        wrong["keys"][0]["last"] = row(7, "2")
        extra = self.report()
        extra["touched"].append(self.key(6))
        marker = self.report()
        marker["keys"][0]["last"] = ["7", "1", {"unchanged_large": True}]
        for report in (lost, wrong, extra, marker):
            self.assertEqual(self.run_verify(report), "mismatch")

    def silent(self, *args, **changes):
        with self.assertRaises(v.NoAnswer):
            self.run_verify(*args, **changes)
        self.assertFalse((self.folder / "oracle.json").exists())

    def test_what_cannot_be_checked_gets_no_answer(self):
        self.silent(report_sha256="0" * 64)
        self.silent(policy={"orders": {"allowed_ids": [[7, 7]]}})
        for script in ("DELETE FROM orders WHERE id = 7;", "UPDATE orders SET id = 10 WHERE id = 8;",
                       "UPDATE orders SET (status, id) = (1, 10) WHERE id = 8;",
                       "\\shell rm x\n" + SCRIPT, "\\i other.sql\n" + SCRIPT,
                       "UPDATE orders SET status = 1 WHERE id = 7 \\gexec"):
            self.silent(script=script)
        for attribute, value in (("busy", 1), ("counts", {"n_tup_ins": 1, "n_tup_del": 1}),
                                 ("identity", {**IDENTITY, "data_directory": None}),
                                 ("sealed", [("90", row(6, "3")), ("100", row(7, "1")), ("101", row(8))])):
            old = getattr(self, attribute)
            setattr(self, attribute, value)
            self.silent()
            setattr(self, attribute, old)
        self.before[1] = row(7, "3")
        self.silent()
        self.silent(profile="wide_rows")
        self.before[1] = row(7)
        self.silent(profile="unrelated_writes")

    def test_an_incomplete_capture_gets_no_answer(self):
        with self.assertRaises(v.NoAnswer):
            v.judge({"capture_status": "incomplete"}, "key", {})


if __name__ == "__main__":
    unittest.main()
