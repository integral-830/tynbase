"""The server the tests get is the pinned one and has the settings docs/testing.md asks for."""
import pathlib
import subprocess
import tomllib
import unittest

PINS = tomllib.loads((pathlib.Path(__file__).resolve().parent.parent / "versions.toml").read_text())


def ask(sql):
    return subprocess.run(["psql", "-X", "-v", "ON_ERROR_STOP=1", "-Atc", sql], check=True, capture_output=True, text=True).stdout.strip()


class Server(unittest.TestCase):
    def test_version(self):
        self.assertEqual(ask("show server_version").split()[0], PINS["postgresql"]["version"])

    def test_settings(self):
        self.assertGreaterEqual(int(ask("show max_prepared_transactions")), 1)
        self.assertEqual(ask("show listen_addresses"), "")
        self.assertEqual(ask("select pg_jit_available()"), "f")


if __name__ == "__main__":
    unittest.main()
