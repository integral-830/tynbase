"""Pure checks of the S004 drill inputs and verdicts; no PostgreSQL, ZFS or judge."""

import inspect
import json
import struct
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from accept_s004_checks import QUOTA_SCRIPT
from accept import Stop
import accept_s004
from accept_s004_drills import (MILLION, built_record, run_after_undo, postgres_controls, ZFS_DUE, SIZES, Missing, attempt, control_inputs, controls_result, judge, ledger_query,
                                size_result, worst)


class Drills(unittest.TestCase):
    def test_the_seed_record_must_agree_with_the_signed_manifest(self):
        record = {"format": "tyn-s004-seed-record/1", "manifest_digest": "d",
                  "catalog_versions": {name: "804" for name in ("function:5", "table:2", "table:4", "trigger:6")}}
        manifest = {"manifest_digest": "d", "capture": {"rows": [
            {"object": name, "xmin": 804} for name in ("relation:2", "relation:4", "function:5", "trigger:6")]}}
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "record.json"
            path.write_text(json.dumps(record))
            self.assertEqual(built_record(path, manifest), record)
            for changed in ({**manifest, "manifest_digest": "e"}, {**manifest, "capture": {"rows": []}}):
                with self.assertRaisesRegex(Stop, "differs from the signed manifest"):
                    built_record(path, changed)

    def test_a_judge_match_needs_its_exit_and_one_json_line(self):
        with tempfile.TemporaryDirectory() as tmp:
            for number, (code, output, wanted) in enumerate((
                    (0, '{"status":"match"}\n', "match"), (0, "{}", "match"), (0, "", "pending"), (0, "ok", "pending"),
                    (0, "{}\n{}", "pending"), (0, '{"status":"pending"}', "unfinished"),
                    (1, "Traceback", "pending"), (1, '{"status":"mismatch"}', "mismatch"), (2, "{}", "pending"),
                    (4, '{"status":"pending"}', "pending"))):
                with patch("accept_s004_drills.run_command", return_value=(code, output, "")):
                    self.assertEqual(judge(Path(tmp) / str(number), "judge.py"), wanted, (code, output))

    def test_control_inputs_follow_the_interface(self):
        answers = iter(["{}", "", "tyn_capture.ledger_1", '[["7"], ["8"]]', "2", "", "2"])
        asked = []

        def psql(*args, as_agent=False):
            asked.append((args, as_agent))
            return next(answers)

        with tempfile.TemporaryDirectory() as tmp, patch("accept_s004_drills.judge_sql", return_value="catalog.sql"):
            out = Path(tmp) / "key"
            control_inputs(psql, Path(tmp), "key", out)
            self.assertEqual((out / "catalog.json").read_text(), "{}\n")
            self.assertEqual(json.loads((out / "ledger.json").read_text()), {
                "format": "tyn-s004-controls/1", "schema": "tyn_capture", "after_k02": [["7"], ["8"]],
                "entries_after_rollback": 0})
        self.assertEqual([agent for _, agent in asked], [False, True, False, False, False, True, False])
        self.assertIn("ROLLBACK", asked[5][0])
        self.assertIn("image_kind = 'old'", ledger_query("append", "l"))

    def test_a_size_read_needs_every_row_and_every_size(self):
        attempt_id = "0" * 32

        def marker(kind):
            body = b"\n".join([b"tyn-marker/1", kind, attempt_id.encode(), b"1", b"0" * 64, b"", b"", b""])
            return b"M\x01" + bytes(8) + b"tyn\0" + struct.pack(">I", len(body)) + body

        def copy(updates, extra=(), end=b"\xff\xff"):
            messages = [marker(b"OPEN"), *([b"U"] * updates), *extra, marker(b"SEAL")]
            path.write_bytes(b"PGCOPY\n\xff\r\n\x00" + bytes(8)
                             + b"".join(struct.pack(">hi", 1, len(m)) + m for m in messages) + end)
            return path

        def late():
            made = copy(2, [b"U"]).read_bytes()
            sealed = struct.pack(">hi", 1, len(marker(b"SEAL"))) + marker(b"SEAL")
            updated = struct.pack(">hi", 1, 1) + b"U"
            path.write_bytes(made.replace(updated + sealed, sealed + updated))  # the third update after SEAL
            return path

        record = {"attempt": attempt_id, "exit_code": 4, "limit_refusal": True,
                  "measurements": dict.fromkeys(SIZES, 1)}
        with tempfile.TemporaryDirectory() as temporary, patch("accept_s004_drills.MILLION", 3):
            path = Path(temporary) / "full.copy"
            for made, proved, sizes, wanted in (
                    (lambda: copy(3), True, record, "match"), (lambda: None, True, record, "pending"),
                    (lambda: copy(2), True, record, "pending"), (lambda: copy(3, [b"D"]), True, record, "pending"),
                    (lambda: copy(3, end=b""), True, record, "pending"),
                    (late, True, record, "pending"), (lambda: copy(3), False, record, "pending"),
                    (lambda: copy(3), True, {"attempt": attempt_id}, "pending"),
                    (lambda: copy(3), True, {**record, "limit_refusal": False}, "pending"),
                    (lambda: copy(3), True, {**record, "exit_code": 0}, "pending")):
                entry = {"status": "unfinished"}
                size_result(entry, sizes, made(), proved)
                self.assertEqual(entry["status"], wanted, entry)
                self.assertEqual("proof" in entry and "memory" in entry, wanted == "match")
        self.assertEqual(worst(["match", "pending", "mismatch"]), "mismatch")

    def test_a_wrong_case_on_the_previous_build_is_kept_and_does_not_end_the_run(self):
        previous = "a" * 40

        def checked(*command):
            return previous if "rev-parse" in command else ""

        def run_command(command, *args, **kwargs):
            if "run" in command:
                (folder / "verify.log").write_text("row\n")
            return 0, "", ""

        def recovery(record, output, errors):
            record["recovery"] = {"status": "confirmed_clean"}
            return folder

        with tempfile.TemporaryDirectory() as temporary:
            directory, out, folder = (Path(temporary) / name for name in ("work", "out", "attempt"))
            for path in (directory / "previous-tree", out, folder):
                path.mkdir(parents=True)
            (directory / "previous-tree/versions.toml").write_text('[rust]\nversion = "1"\n')
            options = type("Options", (), {"pg_bin": "bin", "database": "d", "seed": "s003", "step": "S005"})
            with patch.multiple("accept_s004_drills", checked=checked, run_command=run_command,
                                recovery_receipt=recovery, seed_manifest=lambda *_: {},
                                judge_sql=lambda *_: directory, stock_case=lambda *_: "mismatch",
                                judge=lambda *_: "match", cargo_env=dict):
                entry = {}
                run_after_undo(options, directory, out, "b" * 40, previous, entry)
        self.assertEqual(entry["status"], "mismatch", entry)
        self.assertIn("every case its verdict", entry["reason"])

        # A rerun that fails after the checker's mismatch does not turn it into unfinished.
        with tempfile.TemporaryDirectory() as temporary:
            directory, out = Path(temporary) / "work", Path(temporary) / "out"
            (directory / "previous-tree").mkdir(parents=True)
            out.mkdir()
            (directory / "previous-tree/versions.toml").write_text('[rust]\nversion = "1"\n')
            with patch.multiple("accept_s004_drills", checked=checked, stock_case=lambda *_: "mismatch",
                                run_command=lambda *a, **_: (0 if "build" in a[0] else 1, "", ""),
                                recovery_receipt=lambda record, *_: record.update(recovery={"status": "confirmed_clean"})
                                or directory, seed_manifest=lambda *_: {}, judge_sql=lambda *_: directory, cargo_env=dict):
                entry = {}
                run_after_undo(options, directory, out, "b" * 40, previous, entry)
        self.assertEqual(entry["status"], "mismatch", entry)
        self.assertIn("did not finish a case", entry["reason"])

    def test_the_rerun_on_a_log_seed_matches_and_s004_says_why_that_seed(self):
        def checked(*command):
            return "a" * 40 if "rev-parse" in command else ""

        def recovery(record, *_):
            record["recovery"] = {"status": "confirmed_clean"}
            return folder

        for step, verdict, wanted in (("S004", "match", "match"), ("S004", "mismatch", "mismatch"),
                                      ("S005", "match", "match")):
            with tempfile.TemporaryDirectory() as temporary:
                directory, out, folder = (Path(temporary) / name for name in ("work", "out", "attempt"))
                for path in (directory / "previous-tree", out, folder):
                    path.mkdir(parents=True)
                (directory / "previous-tree/versions.toml").write_text('[rust]\nversion = "1"\n')
                (folder / "verify.log").write_text("row\n")
                options = type("Options", (), {"pg_bin": "bin", "database": "d", "seed": "log", "step": step})
                with patch.multiple("accept_s004_drills", checked=checked, run_command=lambda *a, **_: (0, "", ""),
                                    recovery_receipt=recovery, seed_manifest=lambda *_: {},
                                    judge_sql=lambda *_: directory, stock_case=lambda *_: verdict,
                                    judge=lambda *_: "match", cargo_env=dict):
                    entry = {}
                    run_after_undo(options, directory, out, "b" * 40, "a" * 40, entry)
            self.assertEqual((entry["status"], entry["rows"], entry["BM-01.c"], entry["seed_capture"]),
                             (wanted, "match", verdict, "log"), entry)
            self.assertEqual("capture-off" in entry.get("capture_off_seed", ""), step == "S004", entry)
            self.assertIn("BM-04.a is not rerun", entry["compared"])

    def test_s005_on_a_zfs_host_runs_the_previous_product_after_undo(self):
        branch = inspect.getsource(accept_s004.main).split('run_reducer_undo(diagnostic', 1)[1]
        self.assertIn('run_after_undo(options, directory, drills, head, options.previous_sha', branch)
        self.assertNotIn("previous_build(", branch)

    def test_postgres_controls_write_no_record_of_their_own_install(self):
        with tempfile.TemporaryDirectory() as temporary, \
                patch.dict("os.environ", {"PGHOST": "h", "PGPORT": "1"}), \
                patch("accept_s004_drills.subprocess.run", return_value=type("Done", (), {"returncode": 0})), \
                patch("accept_s004_drills.psql_runner", return_value=lambda *_, **__: "1\n"), \
                patch("accept_s004_drills.control_checks", return_value="match"), \
                patch("accept_s004_drills.control_inputs",
                      side_effect=lambda psql, directory, mode, out: out.mkdir(parents=True)):
            postgres_controls("key", temporary, "bin")
            self.assertEqual(list((Path(temporary) / "controls/key").iterdir()), [])
        self.assertTrue(any(name.startswith("catalog_versions_recorded") for name in ZFS_DUE))

    def test_controls_need_a_seed_record_and_a_mismatch_stays(self):
        with tempfile.TemporaryDirectory() as tmp, patch("accept_s004_drills.judge", return_value="match"):
            entry = {"status": "unfinished", "sql_checks": {"key": "match"}}
            controls_result(entry, Path(tmp))
            self.assertEqual(entry["status"], "pending")
        for error in (ValueError, Missing):
            entry = {}

            def action():
                entry["status"] = "mismatch"
                raise error("later step")

            attempt(entry, action)
            self.assertEqual(entry["status"], "mismatch")

    def test_the_quota_statement_is_the_judge_s(self):
        self.assertEqual(QUOTA_SCRIPT, "UPDATE public.orders SET status = 3 WHERE id IN "
                                       "(SELECT id FROM public.orders ORDER BY id LIMIT 1000000);\n")


if __name__ == "__main__":
    unittest.main()
