"""Rehearsal of `ci/run accept S000` with fake commands. No server and no harness."""
import contextlib
import hashlib
import io
import json
import pathlib
import tempfile
import tomllib
import unittest
import unittest.mock

import accept

PINS = tomllib.loads((accept.ROOT / "versions.toml").read_text())


class Hosts:
    """Answers each command as two good hosts would, unless a test changes an answer."""

    def __init__(self, root):
        self.root, self.commands, self.runs = root, [], 0
        self.server = {"version": PINS["postgresql"]["version"] + " (Ubuntu)", "fsync": "on", "prepared": "4",
                       "other_host": True, "settings": {}}
        self.measured = {"kernel": PINS["kernel"]["release"], "zfs": PINS["zfs"]["version"] + "-1",
                         "on_pool": True, "open_logins": 0, "strong_roles": 0}
        self.dirty = self.left = ""
        self.verdicts, self.broken, self.test_code = {}, ("mismatch", ["script_writes"]), 0
        self.audits = {}
        self.records = {}  # fields that replace those of a run record, by kind of run
        self.steps = {}  # a results folder that replaces the harness's own, by kind of run

    def reply(self, status, **fields):
        return accept.EXIT[status], json.dumps({"status": status, **fields}) + "\n", ""

    def __call__(self, cmd, env, cwd):
        self.commands.append(" ".join(cmd))
        if cmd[0] == "psql":
            text = cmd[-1]
            out = json.dumps(self.server) if text == accept.SERVER else self.left if text == accept.LEFT else ""
            if text == accept.HOST:
                out = json.dumps(self.measured)
            if text == accept.CPU_LATENCY_SQL:
                out = "00000000\n"
            return 0, out, ""
        if cmd == accept.CPU_LATENCY_CHECK:
            return 0, " 00 00 00 00\n", ""
        if cmd[0] == "git":
            return 0, "abc\n" if cmd[1] == "rev-parse" else self.dirty, ""
        if cmd[0] == "rustc":
            return 0, f"rustc {PINS['rust']['version']} (x)\n", ""
        if cmd[0] == "cargo":
            return self.harness(cmd)
        if "ci/with_postgres.py" in cmd:
            return self.test_code, "", ""
        if "audit" in cmd:
            status, detected = self.broken if "--script" in cmd else self.audits.get(cmd[-1], ("match", []))
            return self.reply(status, detected=detected)
        case = cmd[-1]
        if case not in accept.CASES:  # as the checker does; a Mac folder would find K01.json for k01.json
            return self.reply("usage")
        record = json.loads((accept.ROOT / "fixtures" / "kcases" / f"{case}.json").read_text())
        runs = [{"verdict": r["verdict"], "reason": r["reason"]} for r in record["runs"]]
        status, runs = self.verdicts.get(case, ("match", runs))
        return self.reply(status, runs=runs)

    def harness(self, cmd):
        self.runs += 1
        if "fixture-load" in cmd:
            kind, record = "loads", {"status": "match", "loads": 30, "rows": accept.FULL_ROWS}
        elif "wrong-row" in cmd:
            kind, record = "wrong_row", {"status": "mismatch", "detected": ["wrong_row"]}
        elif "delay:0.10" in cmd:
            kind, record = "delay", {"status": "mismatch", "detected": ["delay"]}
        else:
            metrics = [{"name": n, "limit": 0.01, "half_width": 0.001} for n in accept.METRICS]
            kind = "beside" if "--beside" in cmd else "aa"
            record = {"status": "match", "metrics": metrics, "note": ""}
        record = {"run_id": f"run-{self.runs}", "shortened": False, "detected": [],
                  "versions": {"git_sha": "abc"}, "not_evidence": [], **record}
        record.update(self.records.get(kind, {}))
        step = self.steps.get(kind, "S001" if kind in ("aa", "beside", "delay") else "S000")
        folder = pathlib.Path("bench", "results", step, record["run_id"])
        (self.root / folder / "raw").mkdir(parents=True)
        (self.root / folder / "run.json").write_text(json.dumps(record))
        (self.root / folder / "raw" / "samples.csv").write_text("1\n")
        return self.reply(record["status"], run_dir=str(folder), detected=record["detected"])


class Rehearsal(unittest.TestCase):
    def run_accept(self, change=lambda hosts: None, host="H1", facts=True, dry=False,
                   python=PINS["python"]["version"]):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        root = pathlib.Path(folder.name)
        (root / "facts.txt").write_text("cpu\n" + "".join(f"{line}local\n" for line in accept.DATASET))
        hosts = Hosts(root)
        change(hosts)
        run = accept.Accept(root, dry=dry, run=hosts, python_version=python)
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            status = run.accept(host, root / "facts.txt" if facts else None)
        if run.summary["problem"]:
            print(f"  accept {status}: {run.summary['problem']}")
        return status, run, hosts, root

    def ran(self, hosts, text):
        return sum(text in command for command in hosts.commands)

    def test_good_hosts_match_and_the_files_are_sealed(self):
        status, run, hosts, root = self.run_accept()
        self.assertEqual(status, "match", run.summary)
        self.assertEqual([self.ran(hosts, t) for t in ("fixture-load", "audit k02", "delay:0.10", "wrong-row")],
                         [1, 2, 10, 10])  # K02 is audited as written and damaged
        self.assertEqual(self.ran(hosts, "--release"), 22, "a debug build is never evidence")
        self.assertEqual(self.ran(hosts, "--seconds"), 0)
        results = root / "tests" / "results" / "S000" / run.attempt
        self.assertEqual(json.loads((results / "bm01c.json").read_text())["correct"], 20)
        self.assertEqual(len(json.loads((results / "bm00b.json").read_text())["delay"]), 10)
        runs = root / "bench" / "results"
        # Eleven paired runs, then the loads and ten wrong rows.
        self.assertEqual([len(list((runs / step).iterdir())) for step in ("S001", "S000")], [11, 11])
        sealed = [results, *runs.glob("*/*")]
        self.assertEqual(len(sealed), 23)
        for folder in sealed:
            for line in (folder / "SHA256SUMS").read_text().splitlines():
                digest, name = line.split("  ")
                self.assertEqual(hashlib.sha256((folder / name).read_bytes()).hexdigest(), digest)

    def test_refused_before_anything_runs(self):
        def server(**fields):
            return lambda hosts: hosts.server.update(fields)

        def measured(**fields):
            return lambda hosts: hosts.measured.update(fields)

        for options in ({"change": measured(on_pool=False)}, {"change": measured(kernel="6.8.0-1000-aws")},
                        {"change": measured(zfs="2.2.2-0ubuntu9")},
                        {"change": measured(open_logins=1)}, {"change": measured(strong_roles=1)},
                        {"host": "H2"}, {"facts": False}, {"python": "3.0.0"},
                        {"change": lambda h: setattr(h, "dirty", " M ci/run")},
                        {"change": server(version="17.1")}, {"change": server(fsync="off")},
                        {"change": server(prepared="0")},
                        {"change": server(other_host=False)}):
            status, run, hosts, root = self.run_accept(**options)
            self.assertEqual(status, "usage", run.summary)
            self.assertEqual(self.ran(hosts, "cargo") + self.ran(hosts, "check.py"), 0)
            self.assertFalse((root / "tests").exists())

    def test_the_first_wrong_verdict_stops(self):
        status, run, hosts, root = self.run_accept(lambda h: h.verdicts.update(
            k02=("match", [{"verdict": "PASS", "reason": None}])))
        self.assertEqual(status, "mismatch")
        self.assertEqual((self.ran(hosts, "check.py k03"), self.ran(hosts, "BM-00"), self.ran(hosts, "DROP")), (0, 0, 0))
        found = json.loads((root / "tests" / "results" / "S000" / run.attempt / "bm01c.json").read_text())
        self.assertEqual((found["correct"], found["false_passes"]), (1, 1))

    def test_each_wrong_result_fails(self):
        def records(kind, **fields):
            return lambda hosts: hosts.records.update({kind: fields})

        for expected, change in (
                ("unfinished", lambda h: h.verdicts.update(k14=("unfinished", []))),
                ("mismatch", lambda h: setattr(h, "broken", ("match", []))),
                ("mismatch", lambda h: setattr(h, "test_code", 1)),
                ("unfinished", lambda h: setattr(h, "test_code", 4)),
                ("mismatch", records("loads", status="mismatch")),
                ("mismatch", records("loads", rows=10_000)),
                ("inconclusive", records("loads", not_evidence=["fsync is not on"])),
                ("mismatch", records("aa", status="mismatch", detected=["delay"])),
                ("mismatch", records("delay", status="inconclusive", detected=[])),
                ("mismatch", records("delay", status="mismatch", detected=[])),
                ("inconclusive", records("delay", not_evidence=["debug build of the harness"])),
                ("inconclusive", records("delay", shortened=True)),
                ("mismatch", records("delay", versions={"git_sha": "other"})),
                ("mismatch", records("wrong_row", detected=[])),
                ("unfinished", records("wrong_row", status="unfinished")),
                ("mismatch", lambda h: setattr(h, "left", "tyn_accept"))):
            status, run, _, _ = self.run_accept(change)
            self.assertEqual(status, expected, run.summary)

    def test_a_run_folder_in_the_wrong_place_is_unfinished(self):
        for kind, step in (("aa", "S000"), ("delay", "S000"), ("wrong_row", "S001"), ("loads", "S001")):
            status, run, _, _ = self.run_accept(lambda h: h.steps.update({kind: step}))
            self.assertEqual(status, "unfinished", run.summary)

    def test_an_exit_code_that_disagrees_is_unfinished(self):
        def change(hosts):
            hosts.reply = lambda status, **fields: (0, '{"status": "mismatch"}\n', "")

        self.assertEqual(self.run_accept(change)[0], "unfinished")

    def test_only_the_one_percent_part_may_be_missed(self):
        def missed(*names, note="half-width over the limit or not measured: [..]", drop=(), biased=False):
            metrics = [{"name": n, "limit": 0.03 if n == "commit_p99" else 0.01,
                        "half_width": 0.04 if n in names else 0.001,
                        "ratio_low": 1.001 if biased and n in names else 0.999,
                        "ratio_high": 1.08 if n in names else 1.001}
                       for n in accept.METRICS if n not in drop]
            return lambda h: h.records.update(aa={"status": "inconclusive", "metrics": metrics, "note": note})

        status, run, _, _ = self.run_accept(missed("commit_mean"))
        self.assertEqual((status, len(run.summary["notes"])), ("match", 1))
        for change in (missed("commit_p99"), missed("commit_mean", biased=True),
                       missed(drop=["cpu_per_commit"]), missed(note="too few commits")):
            status, run, hosts, _ = self.run_accept(change)
            self.assertEqual(status, "inconclusive", run.summary)
            self.assertEqual(self.ran(hosts, "delay:0.10"), 10, "an open result does not end the window")

    def test_a_script_that_writes_other_keys_stops(self):
        status, run, hosts, _ = self.run_accept(lambda h: h.audits.update(k15=("mismatch", ["script_writes"])))
        self.assertEqual(status, "mismatch", run.summary)
        self.assertEqual(self.ran(hosts, "BM-00"), 0)

    def test_results_hold_no_server_address_or_password(self):
        def change(hosts):
            hosts.reply = lambda status, **fields: (4, '{"status": "unfinished"}\n', "no route to 10.9.8.7 with pw-7f3a9")

        with unittest.mock.patch.dict("os.environ", {"PGHOST": "10.9.8.7", "PGPASSWORD": "pw-7f3a9"}):
            _, run, _, root = self.run_accept(change)
        kept = [p.read_text() for p in (root / "tests").rglob("*") if p.is_file()]
        self.assertNotIn("10.9.8.7", "".join(kept))
        self.assertNotIn("pw-7f3a9", "".join(kept))
        self.assertIn("no route to <server> with <password>", "".join(kept))

    def test_a_rehearsal_host_can_never_pass(self):
        def mark(hosts):
            facts = hosts.root / "facts.txt"
            facts.write_text(f"{accept.REHEARSAL_MARK}\n" + facts.read_text())

        status, run, hosts, _ = self.run_accept(mark)
        self.assertEqual((status, self.ran(hosts, "cargo")), ("usage", 0), run.summary)

    def reduced(self, hosts):
        facts = hosts.root / "facts.txt"
        facts.write_text(f"{accept.REDUCED_MARK}\nCPU(s): 4\nMem: {31 * 2**30} 0 0\n" + facts.read_text())

    def test_a_reduced_host_runs_no_timing_check_and_says_so(self):
        status, run, hosts, root = self.run_accept(self.reduced, host="H1-reduced")
        self.assertEqual(status, "match", run.summary)
        self.assertEqual([self.ran(hosts, t) for t in ("fixture-load", "delay:0.10", "wrong-row", "--host H1 ")],
                         [1, 0, 10, 0])
        self.assertEqual(self.ran(hosts, "--host H1-reduced "), 11)
        self.assertEqual([s["step"] for s in run.summary["steps"] if s["step"] == "bm00a"], [])
        self.assertEqual((run.summary["host"], run.summary["scope"]), ("H1-reduced", "correctness-only"))
        self.assertEqual(run.summary["not_measured"], accept.NOT_MEASURED)
        self.assertEqual((run.summary["correctness"], run.summary["timing"]), ("match", "not measured"))
        results = root / "tests" / "results" / "S000" / run.attempt
        self.assertEqual(json.loads((results / "bm00b.json").read_text())["delay"], "not measured")

    def test_a_timing_miss_on_h1_leaves_correctness_whole(self):
        status, run, hosts, _ = self.run_accept(
            lambda h: h.records.update(aa={"status": "mismatch", "detected": ["delay"]}))
        self.assertEqual((status, run.summary["correctness"], run.summary["timing"]), ("mismatch", "match", "mismatch"))
        self.assertEqual(self.ran(hosts, "DROP"), 1)  # the undo still ran

    def test_an_error_after_a_timing_miss_leaves_the_mismatch(self):
        def change(hosts):
            hosts.records.update(aa={"status": "mismatch", "detected": ["delay"]})
            real = hosts.__class__.__call__

            class Broken(hosts.__class__):
                def __call__(self, cmd, env, cwd):
                    if "DROP" in cmd[-1]:
                        raise OSError("gone")
                    return real(self, cmd, env, cwd)

            hosts.__class__ = Broken

        status, run, _, _ = self.run_accept(change)
        judged = status, run.summary["correctness"], run.summary["timing"]
        self.assertEqual(judged, ("mismatch", "pending", "mismatch"), run.summary)

    def test_a_small_host_runs_the_timing_checks_and_names_itself(self):
        status, run, hosts, _ = self.run_accept(self.reduced, host="H1-S")
        self.assertEqual(status, "match", run.summary)
        self.assertEqual((self.ran(hosts, "delay:0.10"), self.ran(hosts, "--host H1 ")), (10, 0))
        self.assertEqual((run.summary["host"], run.summary["scope"]), ("H1-S", "small-host"))
        self.assertEqual(self.run_accept(host="H1-S")[0], "usage", "the facts must be of a reduced host")

    def test_a_timing_miss_on_a_small_host_decides_nothing(self):
        for expected, kind, record in (
                ("inconclusive", "aa", {"status": "mismatch", "detected": ["delay"]}),
                ("inconclusive", "delay", {"status": "inconclusive", "detected": []}),
                ("inconclusive", "delay", {"status": "mismatch", "detected": []}),
                ("mismatch", "aa", {"status": "mismatch", "detected": ["checksum"]}),
                ("mismatch", "wrong_row", {"detected": []})):
            def change(hosts, kind=kind, record=record):
                self.reduced(hosts)
                hosts.records.update({kind: record})

            status, run, _, _ = self.run_accept(change, host="H1-S")
            self.assertEqual(status, expected, run.summary)

    def test_a_saturated_delay_keeps_its_inconclusive_reason(self):
        reason = "more than 0.1% of the requests were skipped"
        for host in ("H1", "H1-S"):
            def saturated(hosts):
                if host == "H1-S":
                    self.reduced(hosts)
                hosts.records.update(delay={"status": "inconclusive", "detected": [], "note": reason})

            with self.subTest(host=host):
                status, run, hosts, _ = self.run_accept(saturated, host=host)
                self.assertEqual(status, "inconclusive", run.summary)
                self.assertIn(reason, run.summary["problem"])
                self.assertNotIn("delay missed", run.summary["problem"])
                self.assertEqual([self.ran(hosts, word) for word in ("delay:0.10", "DROP")], [1, 1])
                delay, = json.loads((run.stage / "bm00b.json").read_text())["delay"]
                self.assertEqual((delay["status"], delay["note"]), ("inconclusive", reason))

    def test_a_reduced_host_cannot_be_called_h1_and_h1_cannot_skip_timing_unmarked(self):
        for change, host in ((self.reduced, "H1"), (lambda hosts: None, "H1-reduced")):
            status, run, hosts, _ = self.run_accept(change, host=host)
            self.assertEqual((status, self.ran(hosts, "cargo")), ("usage", 0), run.summary)

    def test_a_dry_run_records_what_a_real_run_would_refuse(self):
        _, run, _, _ = self.run_accept(lambda h: h.measured.update(on_pool=False), dry=True, host="H1")
        self.assertEqual(run.summary["would_refuse"], ["the server's data is not on the dataset tyn/stock"])

    def test_a_dry_run_cannot_pass(self):
        status, run, hosts, root = self.run_accept(dry=True, host=None, facts=False)
        self.assertEqual(status, "inconclusive", run.summary)
        self.assertTrue((run.stage / "NOT_EVIDENCE").is_file())
        self.assertFalse((root / "tests").exists())
        self.assertEqual(list((root / "bench" / "results").glob("*/*")), [])
        self.assertIs(json.loads((run.stage / "accept.json").read_text())["evidence"], False)


if __name__ == "__main__":
    unittest.main()
