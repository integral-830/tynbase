"""The login rules of the measured host on a throwaway local server:
ci/with_postgres.py python ci/unit.py ci/dbtest_hba.py

The loopback address stands in for the load host.
"""
import ipaddress
import json
import os
import pathlib
import socket
import subprocess
import unittest

import accept
import host_setup


def psql(sql, user=None, database="postgres", password=None):
    env = {k: v for k, v in os.environ.items() if k not in ("PGPASSWORD", "PGPASSFILE")}
    env.update(PGHOST="127.0.0.1", PGDATABASE=database, PGPASSFILE=os.devnull, **({"PGUSER": user} if user else {}))
    if password:
        env["PGPASSWORD"] = password
    done = subprocess.run(["psql", "-XqAtw", "-v", "ON_ERROR_STOP=1", "-c", sql], env=env, capture_output=True,
                          text=True, timeout=60)
    return done.returncode, done.stdout.strip()


class Rules(unittest.TestCase):
    def test_only_the_case_roles_log_in_without_the_password(self):
        # The throwaway server listens on no address. Give it one on a free port; its socket stays.
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]
        options = (f"-k {os.environ['PGHOST']} -p {port} -c listen_addresses=127.0.0.1 "
                   "-c max_prepared_transactions=4 -c fsync=off")
        data = os.environ["TYN_PG_DATA"]
        subprocess.run(["pg_ctl", "-D", data, "-w", "-m", "fast", "-l", f"{data}.log", "-o", options, "restart"],
                       check=True, stdout=subprocess.DEVNULL, timeout=60)
        os.environ["PGPORT"] = str(port)
        admin = lambda sql: subprocess.run(["psql", "-XqAtw", "-v", "ON_ERROR_STOP=1", "-c", sql],
                                           capture_output=True, text=True, check=True, timeout=60).stdout.strip()
        rules = pathlib.Path(admin("SHOW hba_file"))
        before = rules.read_text()
        owner = admin("SELECT current_user")
        secret = "test-only-password"

        def restore():
            rules.write_text(before)
            admin("SELECT pg_reload_conf()")
            for role in ("tyn_writer", "tyn_other"):
                admin(f"DROP ROLE IF EXISTS {role}")
            admin("DROP DATABASE IF EXISTS tyn_oracle_hba")
            os.environ.pop("PGPASSWORD", None)

        admin("CREATE ROLE tyn_writer LOGIN")
        admin("CREATE ROLE tyn_other LOGIN")
        admin("CREATE DATABASE tyn_oracle_hba")
        self.addCleanup(restore)
        admin(f"ALTER ROLE \"{owner}\" PASSWORD '{secret}'")
        rules.write_text(host_setup.login_rules(ipaddress.ip_address("127.0.0.1")))
        # The test itself keeps reaching the server with the password once the rules apply.
        os.environ["PGPASSWORD"] = secret
        admin("SELECT pg_reload_conf()")

        self.assertNotEqual(psql("SELECT 1", database="tyn_oracle_hba")[0], 0, "the admin needs a password")
        self.assertEqual(psql("SELECT 1", password=secret), (0, "1"))
        for role in ("tyn_writer", "tyn_other"):
            self.assertEqual(psql("SELECT 1", user=role, database="tyn_oracle_hba"), (0, "1"))
            self.assertNotEqual(psql("SELECT 1", user=role)[0], 0, "only case databases")

        # The pool query reads /proc/mounts, so it runs on Linux only. A throwaway server is on no pool.
        linux = pathlib.Path("/proc/mounts").exists()
        measured = accept.HOST[accept.HOST.index("'on_pool'" if linux else "'open_logins'"):]
        pool = {"on_pool": False} if linux else {}

        def found(password=None):
            code, out = psql("SELECT json_build_object(" + measured, password=password)
            self.assertEqual(code, 0, out)
            return json.loads(out)

        self.assertEqual(found(secret), {**pool, "open_logins": 0, "strong_roles": 0})
        admin("ALTER ROLE tyn_writer CREATEDB")
        rules.write_text("host all all 127.0.0.1/32 trust\n" + rules.read_text())
        admin("SELECT pg_reload_conf()")
        self.assertEqual(found(), {**pool, "open_logins": 1, "strong_roles": 1})


if __name__ == "__main__":
    unittest.main()
