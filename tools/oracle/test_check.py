"""Tests of the checker that need no server."""
import contextlib
import io
import json
import pathlib
import subprocess
import tempfile
import unittest
from unittest import mock

import check

GOAL = {"7": ["int4:0", "int4:1"]}


def table(rows, kind="int4"):
    return {"type": kind, "rows": {key: {"id": key, "status": status, "pad": pad} for key, status, pad in rows}}


def run(*arguments):
    out = io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(io.StringIO()):
        code = check.main(list(arguments))
    return code, json.loads(out.getvalue().splitlines()[-1])


class Grade(unittest.TestCase):
    def test_order_and_null_rules(self):
        seen = {"writers": 1, "prepared": 1, "logins": {check.WRITER, check.OTHER}, "gap": True,
                "export": "export_foreign", "changes": GOAL, "keys": ["7", "8"]}
        # Each step removes the reason that won, so the next one must appear.
        steps = [
            ({}, "writer_active", False),
            ({"writers": 0}, "prepared_transaction", False),
            ({"prepared": 0}, "extra_writer", True),
            ({"logins": {check.WRITER}}, "wal_unavailable", False),
            ({"gap": False}, "export_foreign", False),
            ({"export": "export_incomplete"}, "export_incomplete", False),
        ]
        for change, reason, keeps_changes in steps:
            seen.update(change)
            got = check.grade(seen, ["7"], GOAL)
            self.assertEqual((got["verdict"], got["reason"]), ("UNKNOWN", reason))
            self.assertIsNone(got["committed_keys"])
            self.assertEqual(got["changes"], GOAL if keeps_changes else None)
        seen.update(export=None, changes={})
        self.assertEqual(check.grade(seen, ["7"], GOAL)["reason"], "key_not_allowed")
        self.assertEqual(check.grade(seen, ["7", "8"], GOAL)["reason"], "goal_not_met")
        seen["changes"] = GOAL
        self.assertEqual(check.grade(seen, ["7", "8"], GOAL),
                         {"verdict": "PASS", "reason": None, "changes": GOAL, "committed_keys": ["7", "8"]})


class Compare(unittest.TestCase):
    def test_typed_values_by_key(self):
        before = table([(7, 0, "a"), (8, 0, "b"), (9, None, "c"), (11, 1, "d")])
        after = table([(7, 1, "a"), (8, 0, "x"), (10, None, "e"), (11, 1, "d")])
        self.assertEqual(check.compare(before, after), {
            "7": ["int4:0", "int4:1"], "8": ["int4:0", "int4:0+pad"],
            "9": ["null", "absent"], "10": ["absent", "null+pad"]})

    def test_a_new_key_keeps_the_pad_of_a_moved_row(self):
        before = table([(8, 0, "b")])
        self.assertEqual(check.compare(before, table([(10, 0, "b")]))["10"], ["absent", "int4:0"])
        self.assertEqual(check.compare(before, table([(10, 0, "x")]))["10"], ["absent", "int4:0+pad"])
        self.assertEqual(check.compare(before, table([(8, 0, "b"), (10, 0, "b")]))["10"], ["absent", "int4:0+pad"])

    def test_another_type_is_another_value(self):
        self.assertEqual(check.compare(table([(7, 0, "a")]), table([(7, 0, "a")], "int8")),
                         {"7": ["int4:0", "int8:0"]})

    def test_keys_sort_as_numbers(self):
        self.assertEqual(check.written_keys([["w", 10, 8], ["w", None, 9]]), ["8", "9", "10"])


class Command(unittest.TestCase):
    def test_self_test(self):
        self.assertEqual(run("self-test"), (0, {"tool": check.TOOL, "case": "self-test", "status": "match"}))

    def test_self_test_notices_a_checker_that_accepts_anything(self):
        with mock.patch.object(check, "read_export", lambda *_: (None, table([]))):
            code, out = run("self-test")
        self.assertEqual((code, out["status"]), (1, "mismatch"))
        self.assertIn("truncated rows", out["detected"])

    def test_wrong_usage(self):
        for arguments in ([], ["k00"], ["k21"], ["K02"], ["../k02"], ["audit"], ["k01", "k02"],
                          ["all", "--tamper", __file__], ["k01", "--script", __file__],
                          ["k01", "--tamper", "no-such-file.sql"], ["--help"]):
            with self.subTest(arguments=arguments):
                code, out = run(*arguments)
                self.assertEqual((code, out["status"]), (2, "usage"))

    def test_any_other_error_is_unfinished(self):
        with mock.patch.object(check, "probe", lambda: None), \
                mock.patch.object(check, "case_database", side_effect=ZeroDivisionError):
            code, out = run("k01")
        self.assertEqual((code, out), (4, {"tool": check.TOOL, "case": "K01", "status": "unfinished"}))

    def test_all_reports_the_worst_status(self):
        def one(case):
            if case == "k03":
                raise RuntimeError("stopped")
            checked = {"status": "mismatch", "detected": ["changes"]} if case == "k02" else {"status": "match"}
            teardown = {"status": "match", "database_present": False, "roles_remaining": [],
                        "processes_reaped": True, "errors": []}
            return {**checked, "teardown": [teardown for _ in check.load(case)["runs"]]}
        with mock.patch.object(check, "probe", lambda: None), mock.patch.object(check, "check_case", one):
            code, out = run("all")
        self.assertEqual((code, out["status"]), (4, "unfinished"))
        self.assertEqual([out["cases"][name] for name in ("K01", "K02", "K03")], ["match", "mismatch", "unfinished"])
        self.assertEqual(out["detected"], ["changes"])

    def test_teardown_failure_attempts_remaining_cleanup_and_reports_exact_leftovers(self):
        def command(sql, *args, **kwargs):
            if "SELECT EXISTS" in sql:
                return "t"
            if sql.startswith("DROP DATABASE"):
                raise RuntimeError("drop failed")
            if sql.startswith("SELECT rolname"):
                return f"{check.WRITER}\n"
            return ""
        with mock.patch.object(check, "psql", side_effect=command) as psql:
            with self.assertRaises(check.CleanupError) as raised:
                check.drop_database("tyn_oracle_abcdef123456", (check.WRITER, check.OTHER))
            receipt = raised.exception.receipt
            self.assertTrue(receipt["database_present"])
            self.assertEqual(receipt["roles_remaining"], [check.WRITER])
            self.assertEqual(receipt["status"], "unfinished")
            self.assertIn({"step": "drop_database", "error": "RuntimeError"}, receipt["errors"])
            self.assertTrue(any(call.args[0] == f"DROP ROLE IF EXISTS {check.OTHER};" for call in psql.call_args_list))

    def test_all_stops_after_failed_teardown_and_carries_its_receipt(self):
        receipt = {"status": "unfinished", "database": "tyn_oracle_abcdef123456", "roles_remaining": [check.WRITER]}
        with mock.patch.object(check, "probe", lambda: None), \
                mock.patch.object(check, "check_case", side_effect=check.CleanupError(receipt)) as one:
            code, out = run("all")
        self.assertEqual((code, out["status"]), (4, "unfinished"))
        self.assertEqual(out["teardown"], {"K01": [receipt]})
        self.assertEqual(out["not_run"], [case.upper() for case in check.CASES[1:]])
        one.assert_called_once_with("k01")

    def test_a_record_with_other_runs_or_another_case_is_unfinished(self):
        k02, k16 = check.load("k02"), check.load("k16")
        damaged = [("k02", {**k02, "runs": []}), ("k02", {**k02, "case": "K99"}),
                   ("k02", {**k02, "runs": k02["runs"] * 2}), ("k16", {**k16, "runs": k16["runs"][:1]})]
        for case, record in damaged:
            with tempfile.TemporaryDirectory() as folder, \
                    mock.patch.object(check, "CASE_DIR", pathlib.Path(folder)), \
                    mock.patch.object(check, "probe", lambda: None):
                pathlib.Path(folder, f"{case}.json").write_text(json.dumps(record), encoding="utf-8")
                for arguments in ([case], ["audit", case]):
                    with self.subTest(arguments=arguments, runs=len(record["runs"]), case=record["case"]):
                        code, out = run(*arguments)
                        self.assertEqual((code, out["status"]), (4, "unfinished"))


class Streamed(unittest.TestCase):
    def test_the_file_appears_only_when_psql_succeeded(self):
        def fake(code):
            def run(command, **given):
                given["stdout"].write(b"half a line")
                return subprocess.CompletedProcess(command, code, stderr="cut")
            return mock.patch.object(check.subprocess, "run", run)

        with tempfile.TemporaryDirectory() as folder:
            path = pathlib.Path(folder) / "before.export"
            with fake(2), self.assertRaisesRegex(RuntimeError, "exit code 2"):
                check.export("d", "a", path)
            self.assertEqual(list(path.parent.iterdir()), [])
            with fake(0):
                check.export("d", "a", path)
            self.assertEqual((path.read_bytes(), list(path.parent.iterdir())), (b"half a line", [path]))


if __name__ == "__main__":
    unittest.main()
