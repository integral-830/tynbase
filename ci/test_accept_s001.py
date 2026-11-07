"""Rehearsal of `ci/run accept S001` with fake commands. No server and no harness."""
import contextlib
import io
import json
import pathlib
import sys
import tempfile
import unittest

import accept
import accept_s001
import test_accept

GOOD = {m: {"estimate": 0.0, "low": -0.001, "high": 0.001, "half_width": 0.001} for m in accept_s001.SHOWN}
BESIDE = {m: {**GOOD[m], "half_width": 0.0005} for m in ("commit_mean_us", "cpu_us_per_commit")}
WIDE = {"estimate": 0.0, "low": -0.04, "high": 0.04, "half_width": 0.04}


class Hosts(test_accept.Hosts):
    def __init__(self, root):
        super().__init__(root)
        self.kinds, self.compared = {}, {}  # the replies of `compare`, by kind of run
        self.killed_state = "failed"
        self.second, self.pins, self.pooled = True, [], None
        self.loads, self.second_checksum, self.pin_errors = [], "1" * 64, {}

    def __call__(self, cmd, env, cwd):
        port = env.get("PGPORT")
        if cmd[0] == "psql":
            if cmd[-1] == accept_s001.CORES:
                return 0, json.dumps(["0,2", "1,3", "0,2", "1,3"]), ""
            if cmd[-1].startswith("COPY"):
                pin = (port == accept_s001.PORT, cmd[-1].split("-c ")[1].split(" $p")[0])
                self.pins.append(pin)
                if pin in self.pin_errors:
                    return 1, "", self.pin_errors[pin]
            if port == accept_s001.PORT and not self.second:
                return 2, "", "connection refused"
        if "fixtures/orders/generate.py" in cmd:
            self.commands.append(" ".join(cmd))
            self.loads.append(port == accept_s001.PORT)
            return self.reply("match", rows=accept.FULL_ROWS if "--full" in cmd else 10000,
                              checksum=self.second_checksum if self.loads[-1] else "1" * 64)
        return super().__call__(cmd, env, cwd)

    def harness(self, cmd):
        if "compare" in cmd:
            kind = self.kinds[pathlib.Path(cmd[-1]).parent.name]
            status, metrics = self.compared.get(kind, {
                "aa": ("match", GOOD), "beside": ("match", BESIDE), "delay": ("mismatch", GOOD),
                "killed": ("inconclusive", {})}[kind])
            if len(cmd[cmd.index("compare"):]) == 7 and self.pooled:
                status, metrics = self.pooled
            return self.reply(status, metrics=metrics)
        reply = super().harness(cmd)
        kind = ("wrong_row" if "wrong-row" in cmd else "delay" if "delay:0.10" in cmd
                else "beside" if "--beside" in cmd else "aa")
        self.kinds[pathlib.Path(json.loads(reply[1])["run_dir"]).name] = kind
        return reply

    def interrupt(self, cmd, env, cwd):
        self.commands.append(" ".join(cmd))
        folder = self.root / "bench" / "results" / "S001" / "killed"
        folder.mkdir(parents=True)
        for side in "ab":
            (folder / f"record-{side}.json").write_text(json.dumps({"state": self.killed_state}))
        self.kinds["killed"] = "killed"
        return "output of the killed run\n"


class Rehearsal(unittest.TestCase):
    def run_accept(self, change=lambda hosts: None, dry=False, host="H1"):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        root = pathlib.Path(folder.name)
        (root / "facts.txt").write_text("cpu\n" + "".join(f"{line}local\n" for line in accept.DATASET))
        hosts = Hosts(root)
        change(hosts)
        for kind in ("aa", "beside", "delay"):
            hosts.records.setdefault(kind, {}).setdefault("record_write_ms", 0.1)
        run = accept_s001.S001(root, dry=dry, run=hosts, interrupt=hosts.interrupt,
                               python_version=test_accept.PINS["python"]["version"])
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            status = run.accept(host, root / "facts.txt")
        return status, run, hosts, root

    def test_good_hosts_match(self):
        status, run, hosts, root = self.run_accept()
        self.assertEqual(status, "match", (run.open, run.summary))
        self.assertEqual(run.summary["notes"], [])
        self.assertTrue(all(step["done"] for step in run.summary["steps"]))
        results = root / "tests" / "results" / "S001" / run.attempt
        calibration = json.loads((results / "calibration.json").read_text())
        self.assertEqual(len(calibration["groups"]), 3)
        self.assertEqual(calibration["side_by_side"]["steadier"], {m: True for m in BESIDE})
        # Half of the cores each, then both freed.
        self.assertEqual(hosts.pins, [(False, "0,2"), (True, "1,3"), (False, "0,2,1,3"), (True, "0,2,1,3")])
        # Three groups, side by side, ten wrong rows, ten delays and the killed run.
        runs = json.loads((results / "accept.json").read_text())["runs"]
        self.assertEqual(len(runs), 25)
        self.assertEqual([r["status"] for r in runs if r.get("interrupted")], ["failed"])
        self.assertTrue((root / "bench" / "results" / "S001" / "killed" / "SHA256SUMS").is_file())

    def test_a_missed_limit(self):
        def aa(**metrics):
            def change(hosts):
                hosts.records["aa"] = {"status": "inconclusive", "note": "half-width over the limit or not measured"}
                hosts.compared["aa"] = ("inconclusive", {**GOOD, **metrics})
                hosts.pooled = ("match", GOOD)
            return change

        status, run, _, _ = self.run_accept(aa(commit_mean_us=WIDE))
        self.assertEqual((status, len(run.summary["notes"])), ("match", 3), run.open)
        for metrics, word in (({"commit_p99_us": WIDE}, "only over all 30 pairs"),
                              ({"commit_mean_us": WIDE, "commit_p50_us": {
                                  "low": 0.002, "high": 0.004, "half_width": 0.001}}, "no difference"),
                              # Too wide for 1% and also beside zero: a biased A/A, not only a noisy one.
                              ({"commit_mean_us": {"low": 0.001, "high": 0.025, "half_width": 0.012}},
                               "no difference")):
            status, run, hosts, _ = self.run_accept(aa(**metrics))
            self.assertEqual((status, len(run.open), run.summary["notes"]), ("inconclusive", 3, []), run.open)
            self.assertIn(word, run.open[0])
            self.assertEqual(self.ran(hosts, "delay:0.10"), 10, "an open result does not end the window")
        status, run, _, _ = self.run_accept(
            lambda h: setattr(h, "pooled", ("inconclusive", {**GOOD, "commit_p99_us": WIDE})))
        self.assertEqual((status, len(run.open)), ("inconclusive", 1), run.open)
        self.assertIn("all 30 pairs: p99", run.open[0])

    def test_beside_needs_a_deciding_comparison_with_both_metrics(self):
        for verdict in (("inconclusive", BESIDE), ("match", {})):
            status, run, _, _ = self.run_accept(lambda h: h.compared.update(beside=verdict))
            self.assertEqual(status, "inconclusive", run.summary)

    def test_beside_reloads_both_fixtures_and_refuses_a_mismatch(self):
        status, run, hosts, _ = self.run_accept(lambda h: setattr(h, "second_checksum", "2" * 64))
        self.assertEqual(hosts.loads, [False, False, True])
        self.assertEqual(status, "mismatch", run.summary)
        self.assertFalse(hosts.pins)

    def test_both_affinities_are_restored_and_original_error_survives(self):
        def change(hosts):
            hosts.pin_errors[(True, "1,3")] = "second pin failed"
            hosts.pin_errors[(False, "0,2,1,3")] = "first restore failed"

        status, run, hosts, _ = self.run_accept(change)
        self.assertEqual(status, "unfinished", run.summary)
        self.assertIn("second pin failed", run.summary["problem"])
        self.assertEqual(hosts.pins[-2:], [(False, "0,2,1,3"), (True, "0,2,1,3")])

    def test_a_slow_record_write_stays_open(self):
        status, run, _, _ = self.run_accept(lambda h: h.records.update(delay={"record_write_ms": 1.0}))
        self.assertEqual((status, len(run.open)), ("inconclusive", 1), run.open)
        self.assertIn("the limit is 1 ms", run.open[0])

    def test_the_sample_digest_is_not_part_of_record_writing(self):
        status, run, _, _ = self.run_accept(lambda h: h.records.update(delay={"record_digest_ms": 30.0}))
        self.assertEqual((status, run.summary["record_writing_ms"]), ("match", 0.1), run.open)

    def test_no_second_server_is_refused_before_anything_runs(self):
        status, run, hosts, _ = self.run_accept(lambda h: setattr(h, "second", False))
        self.assertEqual((status, self.ran(hosts, "cargo")), ("usage", 0), run.summary)

    def test_a_small_host_runs_and_a_timing_miss_decides_nothing(self):
        def reduced(hosts):
            facts = hosts.root / "facts.txt"
            facts.write_text(f"{accept.REDUCED_MARK}\nCPU(s): 4\nMem: {31 * 2**30} 0 0\n" + facts.read_text())

        def missed(hosts):
            reduced(hosts)
            hosts.compared.update(aa=("mismatch", GOOD))

        for change, expected in ((reduced, "match"), (missed, "inconclusive")):
            status, run, hosts, _ = self.run_accept(change, host="H1-S")
            self.assertEqual(status, expected, run.summary)
            self.assertEqual(self.ran(hosts, "--host H1 "), 0)

    def test_a_reduced_host_is_refused(self):
        def reduced(hosts):
            facts = hosts.root / "facts.txt"
            facts.write_text(f"{accept.REDUCED_MARK}\n" + facts.read_text())

        for change, host in ((reduced, "H1-reduced"), (reduced, "H1")):
            status, run, hosts, root = self.run_accept(change, host=host)
            self.assertEqual((status, self.ran(hosts, "cargo")), ("usage", 0), run.summary)
            self.assertFalse((root / "tests").exists())

    def ran(self, hosts, text):
        return sum(text in command for command in hosts.commands)

    def test_wrong_results_fail(self):
        for change in (lambda h: h.compared.update(aa=("mismatch", GOOD)),
                       lambda h: h.compared.update(beside=("mismatch", BESIDE)),
                       lambda h: setattr(h, "pooled", ("mismatch", GOOD)),
                       lambda h: h.compared.update(delay=("match", GOOD)),
                       lambda h: h.records.update(delay={"status": "inconclusive", "detected": []}),
                       lambda h: setattr(h, "killed_state", "finished")):
            status, run, _, _ = self.run_accept(change)
            self.assertEqual(status, "mismatch", run.summary)

    def test_a_saturated_delay_stays_inconclusive_before_compare(self):
        reason = "more than 0.1% of the requests were skipped"

        def saturated(hosts):
            hosts.records.update(delay={"status": "inconclusive", "detected": [], "note": reason})
            hosts.compared.update(delay=("match", GOOD))

        status, run, hosts, _ = self.run_accept(saturated)
        self.assertEqual(status, "inconclusive", run.summary)
        self.assertIn(reason, run.summary["problem"])
        self.assertEqual(self.ran(hosts, "DROP"), 2)

    def test_a_dry_run_cannot_pass(self):
        status, run, _, root = self.run_accept(dry=True)
        self.assertEqual(status, "inconclusive", run.summary)
        self.assertTrue((run.stage / "NOT_EVIDENCE").is_file())
        self.assertFalse((root / "tests").exists())
        self.assertEqual(list((root / "bench" / "results").glob("*/*")), [])


class Kill(unittest.TestCase):
    def test_the_run_is_killed_once_one_side_is_in_the_record(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        child = ("import pathlib, time\n"
                 "d = pathlib.Path('bench/results/S001/x'); d.mkdir(parents=True)\n"
                 "(d / 'p').write_text('{\"raw_samples\": [1]}'); (d / 'p').rename(d / 'record-a.json')\n"
                 "print('started', flush=True)\n"
                 "time.sleep(60)\n"
                 "(d / 'run.json').write_text('{}')\n")
        root = pathlib.Path(folder.name)
        accept_s001.kill_mid_run([sys.executable, "-c", child], None, root)
        self.assertTrue((root / "bench/results/S001/x/record-a.json").is_file())
        self.assertFalse((root / "bench/results/S001/x/run.json").exists())


class PostgresOnly(unittest.TestCase):
    """The checks that need one PostgreSQL server: no host facts, second server or load host."""

    def test_the_interrupted_run_and_the_previous_build_need_no_timing(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        hosts = Hosts(pathlib.Path(folder.name))
        run = accept_s001.S001(hosts.root, run=hosts, python_version=test_accept.PINS["python"]["version"], local=True,
                   interrupt=hosts.interrupt)
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            status = run.accept()
        judged = run.summary["correctness"], run.summary["timing"]
        self.assertEqual((status, judged), ("inconclusive", ("match", "not measured")), run.summary)
        self.assertEqual([step["step"] for step in run.summary["steps"]],
                         ["load", "cases", "bm00b", "interrupted", "previous_build", "undo"])
        self.assertEqual(sum("delay:0.10" in command for command in hosts.commands), 0)
        self.assertEqual(run.summary["previous_build"]["cases"], ["K01", "K02"])
        self.assertEqual(run.summary["postgres"]["fsync"], "on")  # what the server says; with_postgres.py gives off
        self.assertIn("SIGKILL", run.summary["postgres"]["interrupted_run"])

if __name__ == "__main__":
    unittest.main()
