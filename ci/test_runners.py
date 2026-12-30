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
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from accept import ROOT, Stop, small_host_size
from accept_s002 import (MOUNT, clean_head, cleanup, duration, interrupt_after_slot, main as seed_main, pg_ctl,
                         release_build, stock_regression, stock_suite, timing_result as seed_timing_result)
from accept_s003 import CellRun, LIMIT_NS, TIMINGS, note_attempt, ranks, run_once, timing_result


class Runners(unittest.TestCase):
    def test_small_host_requires_both_resources(self):
        for cpu, gib, expected in ((4, 31, True), (2, 31, False), (4, 29, False)):
            with self.subTest(cpu=cpu, gib=gib):
                self.assertEqual(small_host_size(f"CPU(s): {cpu}\nMem: {gib * 2**30} 0 0\n"), expected)
        self.assertFalse(small_host_size("CPU(s): 4\n"))
        for cpu, gib, expected in ((8, 62, True), (4, 62, False), (8, 32, False)):
            self.assertEqual(small_host_size(f"CPU(s): {cpu}\nMem: {gib * 2**30} 0 0\n", "H1-8"), expected)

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

    def test_relative_timing_requires_verified_same_host_pairs(self):
        for benchmark, key, count, measure in (
                ("BM-12.b", "prepare_ns", 5, seed_timing_result),
                ("BM-04.a", "client_ready_ns", 200, timing_result)):
            with self.subTest(benchmark=benchmark), tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp) / "paired.json"
                candidate = {
                    "benchmark": benchmark, "profile": "P1", "host": "H1", "versions": {"kernel": "pinned"},
                    "sha": "a" * 40, "binary_sha256": "c" * 64,
                }

                def paired(values):
                    pairs = []
                    start = 100
                    for i, value in enumerate(values):
                        order = ["baseline", "candidate"] if i % 2 == 0 else ["candidate", "baseline"]
                        legs = []
                        for side in order:
                            end = start + (value if side == "candidate" else 100)
                            legs.append({"side": side, "status": "match", "attempt": f"{side}-{i}",
                                         "start_ns": start, "end_ns": end})
                            start = end + 1
                        pairs.append(legs)
                    return {
                        **candidate, "format": "tyn-paired-timing/1", "run_id": "b" * 32, "status": "recorded",
                        "candidate": {"sha": "a" * 40, "binary_sha256": "c" * 64},
                        "baseline": {"sha": "b" * 40, "binary_sha256": "d" * 64}, "pairs": pairs,
                    }

                def save(receipt):
                    raw = json.dumps(receipt).encode()
                    path.write_bytes(raw)
                    path.with_name("SHA256SUMS").write_text(f"{sha256(raw).hexdigest()}  paired.json\n")

                accepted = ("b" * 40, "d" * 64)

                def run(host="H1", baseline=path, accepted_baseline=accepted):
                    record = {
                        **candidate, "host": host,
                        "pending_checks": ["relative baseline", "another check"],
                        "samples": [{key: 100, "status": "match"} for _ in range(count)],
                    }
                    status = measure(record, baseline, accepted_baseline)
                    return status, record

                for baseline in (None, path):
                    status, record = run(baseline=baseline)
                    self.assertEqual((status, record["relative_baseline"]["status"]), ("inconclusive", "pending"))
                    self.assertIn("relative baseline", record["pending_checks"])

                save({**candidate, "status": "match", "samples": [{key: 100}] * count})
                self.assertEqual(run()[1]["relative_baseline"]["status"], "pending")
                save(paired([105] * count))
                for designation in (None, ("e" * 40, accepted[1]), (accepted[0], "f" * 64)):
                    status, record = run(accepted_baseline=designation)
                    self.assertEqual((status, record["relative_baseline"]["status"]), ("inconclusive", "pending"))
                    self.assertIn("relative baseline", record["pending_checks"])
                status, record = run()
                comparison = record["relative_baseline"]
                self.assertEqual((status, comparison["status"], comparison["limit_ratio"]), ("inconclusive", "match", 1.05))
                self.assertEqual(comparison["baseline"]["record_sha256"], sha256(path.read_bytes()).hexdigest())
                self.assertEqual(record["pending_checks"], ["another check"])
                self.assertEqual(run(host="H1-S")[1]["relative_baseline"]["status"], "pending")

                save(paired([106] * count))
                status, record = run()
                self.assertEqual((status, record["relative_baseline"]["status"]), ("mismatch", "mismatch"))
                ambiguous = [80, 120, 100, 100, 100] if count == 5 else [100] * 190 + [120] * 10
                save(paired(ambiguous))
                self.assertEqual(run()[1]["relative_baseline"]["status"], "inconclusive")

                path.write_text("{}")
                self.assertEqual(run()[1]["relative_baseline"]["status"], "pending")
                receipt = paired([100] * count)
                for field, bad in (("candidate", {"sha": "b" * 40, "binary_sha256": "c" * 64}),
                                   ("pairs", receipt["pairs"][:-1])):
                    save({**receipt, field: bad})
                    self.assertEqual(run()[1]["relative_baseline"]["status"], "pending")
                receipt["pairs"][0][0]["status"] = "censored"
                save(receipt)
                self.assertEqual(run()[1]["relative_baseline"]["status"], "pending")

    def test_stock_regression_requires_the_complete_core_suite_result(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            build = root / "postgres"
            regress = build / "src/test/regress"
            regress.mkdir(parents=True)
            (build / "src/Makefile.global").write_text("VERSION = 18.7\n")
            (regress / "parallel_schedule").write_text("# Core schedule\ntest: one two\ntest: three\n")
            (regress / "GNUmakefile").touch()
            with self.assertRaisesRegex(ValueError, "build the stock"):
                stock_suite(build, "18.7")
            postgres = build / "src/backend/postgres"
            postgres.parent.mkdir()
            for binary in (postgres, regress / "pg_regress"):
                binary.touch(mode=0o700)
            with mock.patch("accept_s002.invoke", return_value="postgres (PostgreSQL) 18.7\n"):
                suite = stock_suite(build, "18.7")
            for i, (code, message, status) in enumerate((
                    (0, "# All 3 tests passed.\n", "match"),
                    (0, "# All 1 tests passed.\n", "unfinished"),
                    (2, "# 1 of 3 tests failed.\n", "mismatch"),
                    (2, "could not start\n", "unfinished"))):
                with self.subTest(code=code, message=message):
                    def launch(command, **kwargs):
                        self.assertEqual(command[:4], ["make", "-C", str(regress), "check"])
                        self.assertNotIn("PGHOST", kwargs["env"])
                        kwargs["stdout"].write(message.encode())
                        return SimpleNamespace(wait=lambda timeout: code, returncode=code)

                    with (mock.patch("accept_s002.subprocess.Popen", side_effect=launch) as popen,
                          mock.patch.dict("accept_s002.os.environ", {"PGHOST": "unrelated-host"})):
                        record = stock_regression(suite, root / str(i), "18.7")
                    self.assertEqual(record["status"], status)
                    self.assertEqual(record["scheduled_tests"], 3)
                    self.assertEqual((root / str(i) / "stdout.log").read_text(), message)
                    popen.assert_called_once()

    def test_seed_runs_stock_suite_after_the_timed_samples_when_supplied(self):
        for with_stock in (False, True):
            with self.subTest(with_stock=with_stock), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                events = []

                def build(_options, _directory, _dataset, sample, interrupted):
                    events.append("fault" if interrupted else "timed")
                    sample["prepare_ns"] = 100

                def regression(_suite, _directory, _version):
                    events.append("stock")
                    return {"status": "match"}

                args = ["S002", "--host", "H1", "--host-facts", str(root / "facts")]
                if with_stock:
                    args.extend(("--pg-regress-build", str(root / "postgres")))
                with (mock.patch("accept_s002.ROOT", root),
                      mock.patch("accept_s002.preflight", return_value=("facts", {"postgresql": "18.7"})),
                      mock.patch("accept_s002.clean_head", return_value="a" * 40),
                      mock.patch("accept_s002.release_build", return_value={"binary_sha256": "b" * 64}),
                      mock.patch("accept_s002.datasets", return_value=set()),
                      mock.patch("accept_s002.build", side_effect=build),
                      mock.patch("accept_s002.cleanup", return_value="destroyed"),
                      mock.patch("accept_s002.stock_suite", return_value=object()),
                      mock.patch("accept_s002.stock_regression", side_effect=regression),
                      mock.patch("accept_s002.stock_case", return_value="match"),
                      mock.patch("accept_s002.previous_build", return_value={"status": "match", "cases": {"all": "match"}}),
                      mock.patch("accept_s002.signal.signal"), mock.patch("sys.stdout", new=io.StringIO())):
                    self.assertEqual(seed_main(args), 3)
                path, = (root / "bench/results/S002").glob("*/run.json")
                result = json.loads(path.read_text())
                self.assertEqual(events, ["fault"] + ["timed"] * 5 + (["stock"] if with_stock else []))
                self.assertEqual(result["stock_regression"]["status"], "match" if with_stock else "pending")
                self.assertEqual("stock PostgreSQL regression suite" in result["pending_checks"], not with_stock)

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
