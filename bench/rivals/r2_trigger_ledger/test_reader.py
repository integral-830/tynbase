"""Pure rival reader checks. No psql server or harness is invoked."""
from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import tempfile
import subprocess
import sys
import unittest
from unittest import mock

from reader import (METADATA, Incomplete, Session, append_facts, batch_sql, encoded_key, key_facts, main, publish,
                    state, summary_facts)


def relation():
    return {"oid": 42, "schema": "public", "name": "t",
            "ledger_schema": "tyn_capture", "ledger_name": "r_42",
            "key_attnums": [1], "columns": [
                {"attnum": 1, "name": "id", "type_oid": 20, "type_sql": "bigint", "collation": None},
                {"attnum": 2, "name": "value", "type_oid": 25, "type_sql": "text", "collation": 'pg_catalog."C"'}]}


class Fake:
    def __init__(self, result):
        self.result = result
        self.commands = []

    def query(self, sql):
        self.commands.append(sql)
        yield from self.result


class RivalRead(unittest.TestCase):
    def test_reader_timing_ends_at_durable_report(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            catalog = root / "catalog.json"
            catalog.write_text("{}")
            nonce = root / "nonce"
            nonce.write_bytes(bytes(32))
            output = root / "facts.json"
            identity = "00000000-0000-0000-0000-000000000001"
            argv = ["read_append.py", "--sealed-service", "sealed", "--catalog", str(catalog),
                    "--attempt", identity, "--generation", "1", "--nonce-file", str(nonce),
                    "--boot-id", identity, "--pool-load-guid", "1", "--output", str(output)]
            facts = {"capture_status": "complete"}
            stdout = io.StringIO()
            with (mock.patch("sys.argv", argv), mock.patch("reader.Session"),
                  mock.patch("reader.collect", return_value=facts),
                  mock.patch("reader.time.monotonic_ns", side_effect=[100, 170]),
                  redirect_stdout(stdout)):
                self.assertEqual(main("append"), 0)
            self.assertEqual(json.loads(output.read_text()), facts)
            self.assertEqual(json.loads(stdout.getvalue()),
                             {"status": "match", "scope": "capture_facts", "report": str(output),
                              "reader_to_file_ns": 70, "report_fsynced_monotonic_ns": 170})

    def test_key_read_uses_batched_indexable_reads_and_strict_images(self):
        sealed = Fake([{"key": ["1"], "image": ["1", "updated"]},
                       {"key": ["2"], "image": ["2", None]},
                       {"key": ["3"], "image": None}])
        seed = Fake([{"key": ["1"], "image": ["1", "original"]},
                     {"key": ["2"], "image": ["2", None]},
                     {"key": ["3"], "image": None}])
        facts = key_facts(sealed, seed, relation())
        self.assertEqual(len(sealed.commands), 1)
        self.assertEqual(len(seed.commands), 1)
        self.assertIn('SELECT DISTINCT k1::text', sealed.commands[0])
        self.assertIn('r."id" = (k.k1::bigint)', seed.commands[0])
        self.assertIn('VALUES', seed.commands[0])
        self.assertEqual([f["first"] != f["last"] for f in facts], [True, False, False])
        self.assertIsNone(facts[2]["first"])
        self.assertEqual(facts[1]["last"], ["2", None])

    def test_metadata_asks_for_oids_as_numbers(self):
        # PostgreSQL writes an oid in JSON as text, and encoded_key packs a number.
        self.assertIn("'oid', c.oid::int8,", METADATA)
        self.assertIn("'type_oid', a.atttypid::int8,", METADATA)

    def test_absence_and_null_are_distinct_and_key_bytes_are_typed(self):
        fact = state(relation(), ["7"], None, ["7", None])
        self.assertNotEqual(fact["first"], fact["last"])
        self.assertEqual(fact["key"]["encoded"], "000000140000000137")
        self.assertEqual(encoded_key(relation(), ["7"]), fact["key"]["encoded"])
        with self.assertRaises(Incomplete):
            state(relation(), ["7"], ["8", None], None)

    def test_append_restored_and_insert_deleted_keys(self):
        records = [{"sequence": i, "kind": kind, "key": [key], "image": [key, value]}
                   for i, (kind, key, value) in enumerate([
                       ("old", "1", "initial"), ("new", "1", "temporary"),
                       ("old", "1", "temporary"), ("new", "1", "initial"),
                       ("new", "2", None), ("old", "2", None)], 1)]
        facts = append_facts(relation(), records)
        self.assertEqual([f["first"] for f in facts], [["1", "initial"], None])
        self.assertEqual([f["last"] for f in facts], [["1", "initial"], None])
        with self.assertRaises(Incomplete):
            append_facts(relation(), list(reversed(records)))

    def test_summary_keeps_false_first_presence_separate(self):
        facts = summary_facts(relation(), [{"key": ["1"], "touched": True,
                                           "first": None, "last": ["1", None]}])
        self.assertIsNone(facts[0]["first"])
        self.assertEqual(facts[0]["last"], ["1", None])
        with self.assertRaises(Incomplete):
            summary_facts(relation(), [{"key": ["1"], "touched": False, "first": None, "last": None}])

    def test_one_session_consumes_settings_and_reuses_connection(self):
        fake = r"""
import sys
configured = False
for line in sys.stdin:
    if line.startswith('SET DateStyle'):
        configured = True
    elif line.startswith('SELECT'):
        assert configured
        print('{"value":4}', flush=True)
    elif line.startswith(r'\echo '):
        print(line.split()[1], flush=True)
    elif line.startswith(r'\q'):
        break
"""
        spawn = subprocess.Popen
        with mock.patch("reader.subprocess.Popen",
                        side_effect=lambda _cmd, **kw: spawn([sys.executable, "-B", "-c", fake], **kw)) as started:
            with Session("unit_test") as session:
                self.assertEqual(session.one("SELECT 4;"), {"value": 4})
                self.assertEqual(session.one("SELECT 4;"), {"value": 4})
            self.assertEqual(started.call_count, 1)

    def test_text_values_are_quoted_and_durable_output_is_exclusive(self):
        query = batch_sql([["a'\\b"]])
        self.assertIn("'a''\\b'::text", query)
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "result.json"
            publish(path, {"status": "first"})
            self.assertEqual(json.loads(path.read_text()), {"status": "first"})
            self.assertEqual(path.stat().st_mode & 0o077, 0)
            with self.assertRaises(FileExistsError):
                publish(path, {"status": "overwrite"})
            self.assertEqual(json.loads(path.read_text()), {"status": "first"})


if __name__ == "__main__":
    unittest.main()
