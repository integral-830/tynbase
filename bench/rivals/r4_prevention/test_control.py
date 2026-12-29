"""Pure classification and artifact checks; no database is contacted."""
import json
from pathlib import Path
import tempfile
import unittest

from control import classify_prevention, publish, source


class ControlTest(unittest.TestCase):
    def test_classify_only_rule_refusal(self):
        self.assertEqual(classify_prevention(0, ""), "allowed")
        self.assertEqual(classify_prevention(3, "ERROR:  42501: r4_key_not_allowed"), "blocked")
        self.assertEqual(classify_prevention(3, "ERROR:  42501: unrelated privilege failure"), "incomplete")
        self.assertEqual(classify_prevention(2, "connection refused"), "incomplete")
        self.assertEqual(classify_prevention(0, "WARNING: extra diagnostic"), "incomplete")

    def test_a_report_can_name_its_revision_and_host(self):
        with tempfile.TemporaryDirectory() as folder:
            facts = Path(folder) / "facts.txt"
            facts.write_bytes(b"abc")
            found = source(facts)
            self.assertEqual((len(found["sha"]), found["host_facts_sha256"][:8]), (40, "ba7816bf"))

    def test_report_is_private_and_not_replaced(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "case.json"
            publish(path, {"status": "incomplete", "product_verdict": None})
            self.assertEqual(json.loads(path.read_text())["status"], "incomplete")
            self.assertEqual(path.stat().st_mode & 0o077, 0)
            with self.assertRaises(FileExistsError):
                publish(path, {"status": "observed"})
            self.assertIsNone(json.loads(path.read_text())["product_verdict"])


if __name__ == "__main__":
    unittest.main()
