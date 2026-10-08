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
WIDE = {"estimate": 0.0, "low": -0.04, "high": 0.04, "half_width": 0.04}


class Hosts(test_accept.Hosts):
    def __init__(self, root):
        super().__init__(root)
        self.kinds, self.compared = {}, {}  # the replies of `compare`, by kind of run
        self.killed_state = "failed"

    def __call__(self, cmd, env, cwd):
        if "fixtures/orders/generate.py" in cmd:
            self.commands.append(" ".join(cmd))
            return self.reply("match")
        return super().__call__(cmd, env, cwd)

    def harness(self, cmd):
        if "compare" in cmd:
            kind = self.kinds[pathlib.Path(cmd[-1]).parent.name]
            status, metrics = self.compared.get(kind, {
                "aa": ("match", GOOD), "delay": ("mismatch", GOOD), "killed": ("inconclusive", {})}[kind])
            return self.reply(status, metrics=metrics)
        reply = super().harness(cmd)
        kind = "wrong_row" if "wrong-row" in cmd else "delay" if "delay:0.10" in cmd else "aa"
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
    def run_accept(self, change=lambda hosts: None, dry=False):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        root = pathlib.Path(folder.name)
        (root / "facts.txt").write_text("cpu\n" + "".join(f"{line}local\n" for line in accept.DATASET))
        hosts = Hosts(root)
        change(hosts)
        run = accept_s001.S001(root, dry=dry, run=hosts, interrupt=hosts.interrupt,
                               python_version=test_accept.PINS["python"]["version"])
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            status = run.accept("H1", root / "facts.txt")
        return status, run, hosts, root

    def test_good_hosts_stay_open_only_for_the_side_by_side_pairs(self):
        status, run, hosts, root = self.run_accept()
        self.assertEqual(status, "inconclusive", run.summary)
        self.assertEqual(len(run.open), 1, run.open)
        self.assertIn("side-by-side", run.summary["problem"])
        self.assertTrue(all(step["done"] for step in run.summary["steps"]))
        self.assertEqual(run.summary["notes"], [])
        results = root / "tests" / "results" / "S001" / run.attempt
        self.assertEqual(len(json.loads((results / "calibration.json").read_text())["groups"]), 3)
        # Three groups, ten wrong rows, ten delays and the killed run.
        runs = json.loads((results / "accept.json").read_text())["runs"]
        self.assertEqual(len(runs), 24)
        self.assertEqual([r["status"] for r in runs if r.get("interrupted")], ["failed"])
        self.assertTrue((root / "bench" / "results" / "S001" / "killed" / "SHA256SUMS").is_file())

    def test_a_missed_limit(self):
        def aa(**metrics):
            def change(hosts):
                hosts.records["aa"] = {"status": "inconclusive", "note": "half-width over the limit or not measured"}
                hosts.compared["aa"] = ("inconclusive", {**GOOD, **metrics})
            return change

        _, run, _, _ = self.run_accept(aa(commit_mean_us=WIDE))
        self.assertEqual((len(run.open), len(run.summary["notes"])), (1, 3), run.open)
        for metrics, word in (({"commit_p99_us": WIDE}, "p99 misses 3%"),
                              ({"commit_mean_us": WIDE, "commit_p50_us": {
                                  "low": 0.002, "high": 0.004, "half_width": 0.001}}, "no difference")):
            status, run, hosts, _ = self.run_accept(aa(**metrics))
            self.assertEqual((status, len(run.open), run.summary["notes"]), ("inconclusive", 4, []), run.open)
            self.assertIn(word, run.open[0])
            self.assertEqual(self.ran(hosts, "delay:0.10"), 10, "an open result does not end the window")

    def ran(self, hosts, text):
        return sum(text in command for command in hosts.commands)

    def test_wrong_results_fail(self):
        for change in (lambda h: h.compared.update(aa=("mismatch", GOOD)),
                       lambda h: h.compared.update(delay=("match", GOOD)),
                       lambda h: h.records.update(delay={"status": "inconclusive", "detected": []}),
                       lambda h: setattr(h, "killed_state", "finished")):
            status, run, _, _ = self.run_accept(change)
            self.assertEqual(status, "mismatch", run.summary)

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


if __name__ == "__main__":
    unittest.main()
