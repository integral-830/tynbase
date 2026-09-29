"""Checks that need a server and a superuser: python ci/with_postgres.py python fixtures/orders/dbtest_server.py

The connection comes from PGHOST, PGPORT, PGUSER and PGDATABASE. The test creates and
drops the database tyn_orders_test and the role tyn_orders_test_writer.
"""

import json
import subprocess
import sys
import unittest
from hashlib import sha256, sha512
from pathlib import Path

import generate

HERE = Path(__file__).resolve().parent
DATABASE = "tyn_orders_test"
WRITER = "tyn_orders_test_writer"
SEED = 20260926


def load(rows):
    done = subprocess.run(
        [sys.executable, HERE / "generate.py", "--database", DATABASE, "--rows", str(rows)],
        capture_output=True, text=True,
    )
    if done.returncode != 0:
        raise AssertionError(done.stderr)
    return json.loads(done.stdout.splitlines()[-1])


def sql(text):
    return generate.psql(text, DATABASE)


def as_writer(text):
    # Changes session_user as a login would, without needing a rule in pg_hba.conf.
    return sql(f"SET SESSION AUTHORIZATION {WRITER};\n{text}")


def checksum():
    return sql(generate.CHECKSUM)


def expected_checksum(rows):
    """The rule from generate.py, written again without SQL."""
    ids = [i for i in range(1, rows + 2) if i != 10][:rows]
    digests = []
    for i in ids:
        h = sha512(f"{SEED}:{i}".encode())
        status = {7: 0, 8: 0, 9: "null"}.get(i, h.digest()[0] % 4)
        digests.append(sha256(f"{i}:{status}:{h.hexdigest()}".encode()).digest())
    return sha256(b"".join(digests)).hexdigest()


def drop():
    generate.psql(f"DROP DATABASE IF EXISTS {DATABASE}; DROP ROLE IF EXISTS {WRITER};")


class Table(unittest.TestCase):
    def setUp(self):
        drop()
        self.addCleanup(drop)

    def test_content_is_the_same_on_every_load(self):
        for rows in (9, 10, 1000):
            first, second = load(rows), load(rows)
            self.assertEqual(first, second)
            self.assertEqual(first["status"], "match")
            self.assertEqual(first["rows"], rows)
            self.assertEqual(first["checksum"], expected_checksum(rows))
        # 47 rows a page is what the size of --full rests on.
        self.assertEqual(first["heap_bytes"], -(-1000 // 47) * 8192)
        self.assertEqual(
            sql("SELECT id, status IS NULL, status FROM orders WHERE id BETWEEN 7 AND 10 ORDER BY id;"),
            "7|f|0\n8|f|0\n9|t|",
        )

    def test_checksum_sees_content_and_not_layout(self):
        before = load(1000)["checksum"]
        sql("UPDATE orders SET pad = pad WHERE id % 3 = 0; DELETE FROM orders WHERE id = 5;")
        self.assertNotEqual(checksum(), before)
        load(1000)
        sql("UPDATE orders SET pad = pad WHERE id % 3 = 0;")
        self.assertEqual(checksum(), before)
        seen = {before}
        for change in ("UPDATE orders SET status = 1 WHERE id = 7",
                       "UPDATE orders SET status = NULL WHERE id = 7",
                       "UPDATE orders SET pad = pad || 'x' WHERE id = 7",
                       "UPDATE orders SET id = 10 WHERE id = 7",
                       "DELETE FROM orders WHERE id = 7"):
            changed = sql(f"BEGIN; {change}; {generate.CHECKSUM} ROLLBACK;")
            self.assertNotIn(changed, seen)
            seen.add(changed)


class Audit(unittest.TestCase):
    def setUp(self):
        drop()
        self.addCleanup(drop)
        load(100)
        sql(f"CREATE ROLE {WRITER} LOGIN; GRANT SELECT, INSERT, UPDATE, DELETE ON orders TO {WRITER};")
        self.install()

    def install(self):
        sql((HERE / "audit.sql").read_text())

    def records(self):
        records = sql("SELECT n, login, op, key_before, key_after FROM tyn_audit.record ORDER BY n;")
        self.assertEqual(sql("SELECT n FROM tyn_audit.counter;"),
                         sql("SELECT count(*) FROM tyn_audit.record;"))
        return records.splitlines()

    def test_records(self):
        as_writer("""
            BEGIN;
            UPDATE orders SET status = 1 WHERE id = 7;
            UPDATE orders SET status = 1 WHERE id = 8;
            UPDATE orders SET status = 0 WHERE id = 8;
            SAVEPOINT a;
            UPDATE orders SET status = 2 WHERE id = 9;
            ROLLBACK TO a;
            COMMIT;
            BEGIN;
            UPDATE orders SET status = 2 WHERE id = 9;
            ROLLBACK;
            INSERT INTO orders VALUES (7, 1, 'x') ON CONFLICT DO NOTHING;
            UPDATE orders SET status = 1 WHERE id = 10;
            INSERT INTO orders VALUES (10, NULL, 'x');
            UPDATE orders SET id = 1000 WHERE id = 10;
            DELETE FROM orders WHERE id = 1000;
        """)
        self.assertEqual(self.records(), [
            f"1|{WRITER}|UPDATE|7|7",
            f"2|{WRITER}|UPDATE|8|8",
            f"3|{WRITER}|UPDATE|8|8",
            f"4|{WRITER}|INSERT||10",
            f"5|{WRITER}|UPDATE|10|1000",
            f"6|{WRITER}|DELETE|1000|",
        ])

    def test_replica_mode_is_recorded(self):
        sql("SET session_replication_role = replica; UPDATE orders SET status = 1 WHERE id = 7;")
        self.assertEqual(len(self.records()), 1)

    def test_writer_cannot_touch_the_audit(self):
        for attempt in ("SELECT * FROM tyn_audit.record",
                        "SELECT * FROM tyn_audit.counter",
                        "INSERT INTO tyn_audit.record VALUES (1, 'x', 'INSERT', 1, 1)",
                        "UPDATE tyn_audit.counter SET n = 5",
                        "DELETE FROM tyn_audit.record",
                        "TRUNCATE tyn_audit.record",
                        "TRUNCATE orders",
                        "DROP SCHEMA tyn_audit CASCADE",
                        "ALTER TABLE orders DISABLE TRIGGER tyn_audit",
                        "DROP TRIGGER tyn_audit ON orders",
                        "SET session_replication_role = replica",
                        "CREATE TEMP TABLE t (id bigint); CREATE TRIGGER t AFTER INSERT ON t"
                        " FOR EACH ROW EXECUTE FUNCTION tyn_audit.write_record()"):
            with self.assertRaisesRegex(RuntimeError, "permission denied|must be owner", msg=attempt):
                as_writer(attempt + ";")
        self.assertEqual(self.records(), [])
        # The schema is closed, and so is each object in it.
        sql(f"GRANT USAGE ON SCHEMA tyn_audit TO {WRITER};")
        self.assertEqual(sql(f"""
            SELECT has_table_privilege('{WRITER}', 'tyn_audit.record', 'SELECT, INSERT, UPDATE, DELETE'),
                   has_table_privilege('{WRITER}', 'tyn_audit.counter', 'SELECT, INSERT, UPDATE, DELETE'),
                   has_function_privilege('{WRITER}', 'tyn_audit.write_record()', 'EXECUTE');"""), "f|f|f")

    def test_remove_and_install_again(self):
        as_writer("UPDATE orders SET status = 1 WHERE id = 7;")
        with self.assertRaisesRegex(RuntimeError, "already exists"):
            self.install()
        self.assertEqual(len(self.records()), 1)
        sql((HERE / "audit_remove.sql").read_text())
        self.assertEqual(sql("SELECT count(*) FROM pg_trigger WHERE tgrelid = 'orders'::regclass;"), "0")
        as_writer("UPDATE orders SET status = 1 WHERE id = 7;")
        self.install()
        self.assertEqual(self.records(), [])


if __name__ == "__main__":
    unittest.main()
