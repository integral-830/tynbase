"""Pure checks for storage benchmark timing and evidence handling."""

import io
import json
import shlex
import shutil
import sys
import tempfile
import tomllib
import unittest
import uuid
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from accept import ROOT, Stop, small_host_size
from accept_s002 import MOUNT, clean_head, cleanup, duration, interrupt_after_slot, pg_ctl, release_build
from accept_s003 import CellRun, LIMIT_NS, TIMINGS, note_attempt, ranks, run_once, timing_result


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

    def test_absolute_success_leaves_benchmark_inconclusive(self):
        for host, value, outcome in (("H1", LIMIT_NS, "match"), ("H1-S", LIMIT_NS + 1, "inconclusive"),
                                     ("H1", LIMIT_NS + 1, "mismatch")):
            with self.subTest(host=host, value=value):
                timing = {"host": host, "samples": [{"client_ready_ns": value}] * 200}
                self.assertEqual(timing_result(timing), "mismatch" if outcome == "mismatch" else "inconclusive")
                self.assertEqual(timing["absolute_outcome"], outcome)
                self.assertEqual(timing["status"], "inconclusive")

    def test_duplicate_attempt_cannot_count_twice(self):
        seen = set()
        attempt = "a" * 32
        first, duplicate = {}, {}
        note_attempt(first, seen, attempt)
        with self.assertRaisesRegex(Stop, "duplicate attempt"):
            note_attempt(duplicate, seen, attempt)
        self.assertEqual(first, {"attempt": attempt})
        self.assertEqual(duplicate["status"], "mismatch")

    def test_only_the_supplied_untracked_manifest_is_allowed_in_clean_checkout(self):
        path = Path("seeds/verified.json")
        with mock.patch("accept_s002.invoke", side_effect=[f"?? {path}\n", "abc\n"]):
            self.assertEqual(clean_head(path), "abc")
        for status in (f" M {path}", "?? seeds/other.json", "?? None"):
            with mock.patch("accept_s002.invoke", return_value=status), self.assertRaisesRegex(ValueError, "must be clean"):
                clean_head(path)

    def test_release_receipt_rejects_a_changed_head(self):
        version = tomllib.loads((ROOT / "versions.toml").read_text())["rust"]["version"]
        def build(command, **_):
            binary = Path(command[-1]) / "release" / "tynbase"
            binary.parent.mkdir()
            binary.write_bytes(b"built from the checkout")
            return SimpleNamespace(returncode=0, wait=lambda **_: 0)

        with tempfile.TemporaryDirectory() as folder:
            with (mock.patch("accept_s002.clean_head", side_effect=["first", "second"]),
                  mock.patch("accept_s002.invoke", side_effect=[f"rustc {version} (test)", f"cargo {version} (test)"]),
                  mock.patch("accept_s002.subprocess.Popen", side_effect=build) as popen,
                  self.assertRaisesRegex(ValueError, "changed during build")):
                release_build(Path(folder), "first")
            args = popen.call_args.args[0]
            self.assertEqual(args[:7], ["rustup", "run", version, "cargo", "build", "--release", "--locked"])

    def test_snapshot_with_dependent_clones_is_never_destroyed(self):
        dataset = "tyn/seeds/test"
        snapshot = f"{dataset}@seed"
        with (mock.patch("accept_s002.datasets", return_value={dataset, snapshot}),
              mock.patch("accept_s002.Path.stat", side_effect=FileNotFoundError),
              mock.patch("accept_s002.invoke", side_effect=[f"{MOUNT / 'test'}\tyes", "tyn/workers/child"]) as invoke,
              self.assertRaisesRegex(RuntimeError, "dependent clones")):
            cleanup(dataset)
        self.assertEqual(invoke.call_count, 2)
        self.assertEqual(invoke.call_args.args[-2:], ("clones", snapshot))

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

    def test_failed_attempt_retains_id_and_cleanup_observation(self):
        with tempfile.TemporaryDirectory() as folder:
            attempt = "b" * 32
            receipt = Path(folder) / "attempts.json"
            command = [sys.executable, "-c", f"import sys; sys.stderr.write('attempt {attempt} dataset example'); sys.exit(4)"]
            remote = SimpleNamespace(attempts_path=receipt, seen=set(), attempts=[], cell=lambda *_: CellRun(command),
                                     helper=lambda *_args, **_kwargs: json.dumps({"cleanup": {"dataset_present": True}}))
            with self.assertRaisesRegex(RuntimeError, "exited before readiness"):
                run_once(remote, folder, "unused.sql", "bm04a")
            saved = json.loads(receipt.read_bytes())[0]
            self.assertEqual(saved["attempt"], attempt)
            self.assertEqual(saved["exit_code"], 4)
            self.assertEqual(saved["status"], "unfinished")
            self.assertTrue(saved["cleanup"]["dataset_present"])

    def test_cancellation_reaches_the_remote_child(self):
        folder = Path("/tmp") / f"tyn-s003-{uuid.uuid4().hex}"
        folder.mkdir(mode=0o700)
        self.addCleanup(shutil.rmtree, folder)
        fake = folder / "fake.py"
        stopped = folder / "stopped"
        event = {"event": "ready", "attempt": "a" * 32, "port": 50000}
        fake.write_text(f"""import signal
from pathlib import Path
def stop(*_):
    Path({str(stopped)!r}).touch()
    raise SystemExit(0)
signal.signal(signal.SIGTERM, stop)
print({json.dumps(event)!r}, flush=True)
signal.pause()
""")
        executable = folder / "tynbase"
        executable.write_text(f"#!/bin/sh\nexec {shlex.join([sys.executable, str(fake)])}\n")
        executable.chmod(0o700)
        helper = Path(__file__).with_name("accept_s003.py")
        command = [sys.executable, "-B", helper, "_cell", folder, "tyn_orders", "/no-pg", "seed", "unused.sql"]
        with self.assertRaises(TimeoutError), CellRun(command) as cell:
            self.assertEqual(cell.ready()[0], event)
            raise TimeoutError("test timeout")
        self.assertTrue(stopped.exists())
        self.assertEqual(cell.process.returncode, 4, cell.errors.decode(errors="replace"))
