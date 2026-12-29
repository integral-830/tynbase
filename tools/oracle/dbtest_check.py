"""Run the checker against a server: ci/with_postgres.py python ci/unit.py tools/oracle/dbtest_check.py

One test stops the server, so it must be a throwaway one.
"""
import json
import os
import pathlib
import subprocess
import sys
import tempfile
import time
import unittest

import check

CHECK = str(pathlib.Path(check.__file__))
BROKEN = str(check.CASE_DIR / "broken" / "k02.sql")
LEFTOVERS = ("SELECT datname FROM pg_database WHERE datname LIKE 'tyn\\_%' "
             "UNION ALL SELECT rolname FROM pg_roles WHERE rolname LIKE 'tyn\\_%';")


def run(*arguments, **env):
    done = subprocess.run([sys.executable, CHECK, *arguments], capture_output=True, text=True,
                          env={**os.environ, **env}, timeout=600)
    out = json.loads(done.stdout.splitlines()[-1])
    if done.returncode != check.EXIT[out["status"]]:
        raise AssertionError(f"exit code {done.returncode} and status {out['status']} disagree: {done.stderr}")
    if out["status"] == "unfinished" or done.returncode == 2:
        print(done.stderr, file=sys.stderr)
    return done.returncode, out


def sql_file(folder, text):
    path = pathlib.Path(folder, f"{len(os.listdir(folder))}.sql")
    path.write_text(text, encoding="utf-8")
    return str(path)


class Server(unittest.TestCase):
    def tearDown(self):
        self.assertEqual(check.psql(LEFTOVERS), "")

    def test_all_cases(self):
        code, out = run("all")
        self.assertEqual((code, out["status"]), (0, "match"), out)
        self.assertEqual(out["cases"], {case.upper(): "match" for case in check.CASES})

    def test_every_script_writes_what_its_record_says(self):
        for case in check.CASES:
            with self.subTest(case=case):
                code, out = run("audit", case)
                self.assertEqual(code, 0, out)

    def test_broken_k02_fails_the_script_check(self):
        code, out = run("audit", "k02", "--script", BROKEN)
        self.assertEqual((code, out["detected"]), (1, ["script_writes"]))
        self.assertEqual(out["runs"], [{"id": "main", "script_writes": ["7"]}])

    def test_tamper(self):
        with tempfile.TemporaryDirectory() as folder:
            for text in ("UPDATE orders SET status = 3 WHERE id = 50;",
                         "UPDATE orders SET pad = 'x' WHERE id = 50;",
                         "UPDATE orders SET status = 0 WHERE id = 7;",
                         "DELETE FROM orders WHERE id = 101;"):
                with self.subTest(text=text):
                    code, out = run("k01", "--tamper", sql_file(folder, text))
                    self.assertEqual(code, 1, out)
                    self.assertIn("wrong_row", out["detected"])
            code, out = run("k01", "--tamper", sql_file(folder, "UPDATE orders SET status = status WHERE id = 50;"))
            self.assertEqual(code, 0, out)
            code, out = run("k12", "--tamper", sql_file(folder, "UPDATE orders SET pad = 'corrupt' WHERE id = 10;"))
            self.assertEqual(code, 1, out)
            self.assertIn("wrong_row", out["detected"])
            noop = sql_file(folder, "SELECT 1;")
            self.assertEqual(run("k16", "--tamper", noop)[0], 2)
            code, out = run("k01", "--tamper", sql_file(folder, "SELECT no_such_column;"))
            self.assertEqual(code, 4, out)

    def test_a_role_that_existed_before_is_kept(self):
        check.psql("CREATE ROLE tyn_writer LOGIN;")
        try:
            self.assertEqual(run("k01")[0], 0)
            self.assertEqual(check.psql(LEFTOVERS).split(), ["tyn_writer"])
        finally:
            check.psql("DROP ROLE tyn_writer;")

    def test_a_script_that_never_sleeps_is_unfinished(self):
        with tempfile.TemporaryDirectory() as folder:
            busy = sql_file(folder, "DO $$ BEGIN LOOP END LOOP; END $$;")
            self.assertEqual(run("audit", "k13", "--script", busy)[0], 4)

    def test_truncated_export_is_refused(self):
        with check.case_database() as (db, _):
            whole = check.export(db, "this-attempt")
            state, table = check.read_export(whole, "this-attempt")
            self.assertEqual((state, len(table["rows"])), (None, check.ROWS))
            lines = whole.splitlines(keepends=True)
            for cut in ("".join(lines[:-1]), whole[:len(whole) // 2], whole[:-1], lines[0]):
                self.assertEqual(check.read_export(cut, "this-attempt"), ("export_incomplete", None))
            self.assertEqual(check.read_export(whole, "another"), ("export_foreign", None))
            with tempfile.TemporaryDirectory() as folder:
                streamed = pathlib.Path(folder) / "before.export"
                check.export(db, "this-attempt", streamed)
                self.assertEqual(streamed.read_bytes(), whole.encode())

    def test_no_server_is_usage(self):
        self.assertEqual(run("k01", PGHOST="/nonexistent")[0], 2)

    def test_stopped_server_is_unfinished(self):
        data = os.environ["TYN_PG_DATA"]  # set only for the throwaway server
        log = str(pathlib.Path(data).parent / "server.log")
        ctl = ["pg_ctl", "-D", data, "-w", "-l", log]
        # K14 has committed its write and sleeps when the server stops.
        process = subprocess.Popen([sys.executable, CHECK, "k14"], stdout=subprocess.PIPE,
                                   stderr=subprocess.DEVNULL, text=True)
        try:
            deadline = time.monotonic() + 60
            while not check.psql("SELECT 1 FROM pg_stat_activity WHERE usename = 'tyn_writer' "
                                 "AND query LIKE '%pg_sleep%';").strip():
                self.assertLess(time.monotonic(), deadline, "the script never started")
                time.sleep(0.05)
            subprocess.run([*ctl, "-m", "immediate", "stop"], check=True, stdout=subprocess.DEVNULL)
            out = json.loads(process.communicate(timeout=120)[0].splitlines()[-1])
        finally:
            process.kill()
            process.wait()
            subprocess.run([*ctl, "restart"], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.assertEqual(process.returncode, 4)
        self.assertEqual(out, {"tool": check.TOOL, "case": "K14", "status": "unfinished"})
        # The stopped run could not remove its database.
        for name in check.psql("SELECT datname FROM pg_database WHERE datname LIKE 'tyn\\_%';").split():
            check.drop_database(name)
        check.psql("DROP ROLE tyn_writer; DROP ROLE tyn_other;")


if __name__ == "__main__":
    unittest.main()
