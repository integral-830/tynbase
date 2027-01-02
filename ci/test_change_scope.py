import unittest

from change_scope import classify


class Scope(unittest.TestCase):
    def test_only_documentation(self):
        self.assertEqual(classify(b"README.md\0"), "docs")
        self.assertEqual(classify(b"CONTRIBUTING.md\0CHANGELOG.md\0docs/guide/start.md\0docs/brand/logo-dark.png\0"), "docs")

    def test_full_for_mixed_or_incomplete_input(self):
        for diff in (b"", b"README.md", b"docs/x.py\0", b"ci/run\0docs/run.md\0",
                     b"README.md\0.github/workflows/check.yml\0", b"docs/a.md\nci/run\0",
                     b"README.md\0" * 350 + b"Cargo.toml\0"):
            with self.subTest(diff=diff[-40:]):
                self.assertEqual(classify(diff), "full")
