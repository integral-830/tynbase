"""Pure checks for storage benchmark timing and evidence handling."""

import io
import json
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from accept import small_host_size
from accept_s002 import duration, interrupt_after_slot, pg_ctl
from accept_s003 import CellRun, TIMINGS, ranks


class Runners(unittest.TestCase):
    def test_small_host_requires_both_resources(self):
        for cpu, gib, expected in ((4, 31, True), (2, 31, False), (4, 29, False)):
            with self.subTest(cpu=cpu, gib=gib):
                self.assertEqual(small_host_size(f"CPU(s): {cpu}\nMem: {gib * 2**30} 0 0\n"), expected)
        self.assertFalse(small_host_size("CPU(s): 4\n"))

    def test_seed_clock_stops_only_after_a_successful_clean_stop(self):
        with tempfile.TemporaryDirectory() as folder:
            loaded, stopped = (Path(folder) / name for name in ("loaded.ns", "stopped.ns"))
            loaded.write_text("100")
            with mock.patch("accept_s002.subprocess.run") as run, mock.patch("accept_s002.time.monotonic_ns", return_value=125):
                pg_ctl("pg_ctl", stopped, ["-w", "start"])
                self.assertFalse(stopped.exists())
                pg_ctl("pg_ctl", stopped, ["-w", "-m", "fast", "stop"])
                run.assert_called_with(["pg_ctl", "-w", "-m", "fast", "stop"], check=True)
            self.assertEqual(duration(loaded, stopped), 25)
            stopped.write_text("99")
            with self.assertRaisesRegex(ValueError, "out of order"):
                duration(loaded, stopped)

    def test_the_200_start_interval_uses_its_fixed_ranks(self):
        self.assertEqual(ranks(list(range(1, 201))), {"p95_ns": 190, "lower_ns": 183, "upper_ns": 197})
        with self.assertRaisesRegex(ValueError, "200 complete"):
            ranks([1] * 199)

    def test_seed_fault_requires_successful_slot_creation(self):
        slot = b"SELECT pg_create_logical_replication_slot('tyn_ev', 'pgoutput')"
        with tempfile.TemporaryDirectory() as folder:
            receipt = Path(folder) / "slot"
            for sql, actual, expected in ((b"SELECT 1", 0, 0), (slot, 1, 1), (slot, 0, 4)):
                with self.subTest(sql=sql, actual=actual):
                    with (mock.patch("accept_s002.sys.stdin", SimpleNamespace(buffer=io.BytesIO(sql))),
                          mock.patch("accept_s002.subprocess.run", return_value=SimpleNamespace(returncode=actual))):
                        self.assertEqual(interrupt_after_slot("psql", receipt, []), expected)
                    self.assertEqual(receipt.exists(), expected == 4)

    def test_a_ready_event_cannot_hide_incomplete_phases_or_failure(self):
        attempt = "a" * 32
        event = {"event": "ready", "attempt": attempt, "port": 50000}
        timing = {"attempt": attempt, **dict.fromkeys(TIMINGS, 10)}
        for exit_code, missing, failure in ((0, False, None), (4, False, "exited unsuccessfully"),
                                           (0, True, "incomplete timings")):
            with self.subTest(exit_code=exit_code, missing=missing):
                values = {**timing, "first_session_us": None} if missing else timing
                code = f"print({json.dumps(event)!r}, flush=True); print({json.dumps(values)!r}); raise SystemExit({exit_code})"
                with CellRun([sys.executable, "-c", code]) as cell:
                    observed, elapsed = cell.ready()
                    self.assertEqual(observed, event)
                    self.assertGreater(elapsed, 0)
                    if failure:
                        with self.assertRaisesRegex(ValueError, failure):
                            cell.finish(attempt)
                    else:
                        self.assertEqual(cell.finish(attempt), dict.fromkeys(TIMINGS, 10))
