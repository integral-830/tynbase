"""The report verifier on fabricated requests and a fabricated clone. No server."""
import hashlib
import json
import pathlib
import shutil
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
            "policy": {"public.orders": {"allowed_ids": [[7, 8]]}},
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
        self.silent(policy={"public.orders": {"allowed_ids": [[7, 7]]}})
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

    def test_the_counted_form_and_nothing_looser(self):
        counted = ("WITH changed AS (UPDATE public.orders SET status = 1 WHERE id = :key RETURNING 1) "
                   "SELECT 1 / (count(*) = 1)::integer FROM changed;")
        self.assertTrue(v.only_updates("\\set key random(7, 8)\nBEGIN;\n" + counted + "\nEND;\n"))
        self.assertTrue(v.only_updates("UPDATE public.orders SET pad = '--)' WHERE id IN (7, 8);"))
        for script in (counted.replace("public.", ""), counted.replace("SET status", "SET id"),
                       counted.replace("changed", "other"), counted.replace("FROM changed", "FROM changed, t"),
                       counted.replace("RETURNING 1", "RETURNING id"), counted.replace("count(*) = 1", "f() = 1"),
                       counted.replace("id = :key", "true), d AS (DELETE FROM public.orders WHERE true"),
                       "update public.orders set status=(select 1 where true), id=id+100 where id=1;",
                       "UPDATE public.orders SET pad = '--' WHERE id = 7; DELETE FROM public.orders;",
                       "UPDATE public.orders SET pad = E'a\\'' WHERE id = 7; DELETE FROM public.orders; --'"):
            self.assertFalse(v.only_updates(script), script)

    def test_an_incomplete_capture_gets_no_answer(self):
        with self.assertRaises(v.NoAnswer):
            v.judge({"capture_status": "incomplete"}, "key", {})


class DriverRequests(unittest.TestCase):
    """The requests of testdata/s006-requests are in the driver's form; rows and reports are made up."""

    def answer(self, profile, change=None):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        source = pathlib.Path(__file__).parent / "testdata/s006-requests" / profile
        request = json.loads((source / "request.json").read_text())
        folder = pathlib.Path(temp.name) / request["attempt"]
        shutil.copytree(source, folder)
        report = json.loads((folder / "report.json").read_text())
        rows = [text.split("\t") for text in (folder / "orders.copy").read_text().splitlines()]
        rows[0] = report["keys"][0]["last"]  # the trial rewrote id 1; the report is true
        if change:
            change(report)
            (folder / "report.json").write_text(json.dumps(report))
            request["report_sha256"] = sha((folder / "report.json").read_bytes())
            (folder / "request.json").write_text(json.dumps(request))
        others = [text.split("\t") for text in (folder / "s006_unrelated.copy").read_text().splitlines()]

        def query(sql):
            table = "s006_unrelated" if "s006_unrelated" in sql else "orders"
            if "pg_control_system" in sql:
                return [json.dumps(request["connection"]["live_identity"])]
            if "pg_prepared_xacts" in sql:
                return ["0"]
            if "n_tup_ins" in sql:
                return [json.dumps({"n_tup_ins": 3, "n_tup_del": 0})]
            if "pg_attribute" in sql:
                oid, columns = (9, [["id", 23], ["status", 23], ["pad", 25]]) if table == "orders" else (
                    10, [["id", 23], ["status", 23]])
                return [json.dumps({"oid": oid, "columns": columns})]
            if table == "s006_unrelated":
                return [line(["90", *fields]) for fields in others]
            return [line(["100" if i == 0 else "90", *fields]) for i, fields in enumerate(rows)]
        return v.verify(folder, lambda connection: query)

    def test_each_reaches_an_answer_and_a_changed_report_is_a_mismatch(self):
        def change(report):
            report["keys"][0]["last"] = ["1", "0", "p"]

        for profile in ("P1", "wide_rows", "unrelated_writes"):
            with self.subTest(profile):
                self.assertEqual(self.answer(profile), "match")
                self.assertEqual(self.answer(profile, change), "mismatch")


if __name__ == "__main__":
    unittest.main()
