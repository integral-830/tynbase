#!/usr/bin/env python3
"""The S001 run on the measurement hosts. It runs on the load host.

Usage: ci/run accept S001 --host H1 --host-facts <file>
       ci/run accept S001 --dry-run

The preflight, the evidence folders and the fault detection are those of ci/accept.py.
"""
import contextlib
import json
import os
import re
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import accept
from accept import DATABASE, Accept, Stop

GROUPS = 3
# The second server of the side-by-side pairs, made by `ci/host_setup.py beside`.
PORT = "5433"
SECOND = {"PGPORT": PORT}
# Settings that name a cluster and may differ between the two.
OWN = {"port", "data_directory", "config_file", "hba_file", "ident_file"}
# The kernel's thread lists, one per CPU. Two CPUs of one core share theirs.
CORES = ("SELECT json_agg(rtrim(pg_read_file('/sys/devices/system/cpu/' || d || '/topology/thread_siblings_list', "
         "true), E'\\n')) FROM pg_ls_dir('/sys/devices/system/cpu') AS d WHERE d ~ '^cpu[0-9]+$'")
# Run by the server as its own user: the postmaster and every child of it. New children inherit the list.
PIN = ("COPY (SELECT 1) TO PROGRAM 'cat >/dev/null; P=$(head -n1 postmaster.pid); "
       "for p in $P $(pgrep -P $P); do taskset -a -p -c {cpus} $p >/dev/null || [ ! -d /proc/$p ] || exit 1; done'")
P99 = "commit_p99_us"
# The half-width limits of BM-00.a, under the names `compare` uses.
LIMITS = {P99: 0.03, "commit_mean_us": 0.01, "commit_p50_us": 0.01, "cpu_us_per_commit": 0.01}
# The record must show each of these with its spread.
SHOWN = {*LIMITS, "commit_p95_us", "log_bytes_per_commit"}
BESIDE_METRICS = {"commit_mean_us", "cpu_us_per_commit"}


def kill_mid_run(cmd, env, cwd):
    """Start a paired run, kill it once one side of one pair is in its record, return its output."""
    home = cwd / "bench" / "results" / "S001"
    before = set(home.glob("*"))
    with tempfile.TemporaryFile("w+", errors="replace") as out:
        proc = subprocess.Popen(cmd, cwd=cwd, env=env, stdout=out, stderr=out, start_new_session=True)
        try:
            while proc.poll() is None and not any(
                    path.parent not in before and json.loads(path.read_text(encoding="utf-8"))["raw_samples"]
                    for path in home.glob("*/record-*.json")):
                time.sleep(0.2)
        finally:
            # The whole group: `cargo run` starts the harness as a child.
            with contextlib.suppress(ProcessLookupError):
                os.killpg(proc.pid, signal.SIGKILL)
            proc.wait()
        out.seek(0)
        return out.read()


class S001(Accept):
    STEP = "S001"

    def __init__(self, *args, interrupt=kill_mid_run, **kwargs):
        super().__init__(*args, **kwargs)
        self.interrupt, self.folders = interrupt, {}
        self.beside, self.costs = False, []  # a usable second server; record writing times of paired runs
        # Every timed run that was started, also the interrupted and the stopped ones.
        self.summary["runs"] = []

    def harness(self, name, benchmark, *options):
        entry = {"name": name, "status": "stopped"}
        self.summary["runs"].append(entry)
        line, record = super().harness(name, benchmark, *options)
        entry.update(run_id=record.get("run_id"), status=line["status"])
        if benchmark == "BM-00" and "wrong-row" not in options:
            self.costs.append(record.get("record_write_ms"))
        folder = self.root / line["run_dir"]
        self.folders[name] = self.stage / "bench" / folder.name if self.dry else folder  # see collect()
        return line, record

    def compare(self, name, *folders):
        """`compare` over one session or, as one set of pairs, over several."""
        records = [folder / f"record-{side}.json" for folder in folders for side in "ab"]
        return self.tool(name, self.bench("compare", *records))

    def preflight(self, host, facts):
        against = super().preflight(host, facts)
        if self.local:  # one server: the side-by-side pairs are a timing check
            self.summary["postgres"] = {
                "fsync": self.summary["server"]["fsync"],
                "interrupted_run": "SIGKILL of the harness process group; the server keeps running"}
            return against
        reason = self.second_server()
        self.beside = not reason
        reasons = [reason] if reason else []
        if host not in ("H1", *accept.SMALL_HOSTS):  # the shared preflight also lets a reduced host start, for S000 only
            reasons.append("S001 has no reduced mode: --host must be H1, H1-S or H1-8")
        if self.dry:
            self.summary["would_refuse"] += reasons
            return against
        return against + reasons

    def second_server(self):
        """Why the server on the second port cannot be the other side, or nothing."""
        try:
            server = json.loads(self.sql("second-server", accept.SERVER, SECOND))
            measured = json.loads(self.sql("second-host", accept.HOST, SECOND))
        except Stop:
            return f"no second server on port {PORT}: run `ci/host_setup.py beside` on the measured host"

        def same(facts):
            settings = {k: v for k, v in facts["settings"].items() if k not in OWN}
            return facts["version"], facts["fsync"], facts["prepared"], settings

        if same(server) != same(self.summary["server"]):
            return "the two servers differ in version or settings"
        if (measured.get("on_pool"), measured.get("open_logins"), measured.get("strong_roles")) != (True, 0, 0):
            return "the second server is not on the dataset tyn/stock with the same login rules"
        return None

    def load(self, extra=None):
        rows = 10000 if self.dry or self.local else accept.FULL_ROWS
        size = ["--rows", str(rows)] if self.dry or self.local else ["--full"]
        line = self.tool("load", [self.py, "-B", "fixtures/orders/generate.py", "--database", DATABASE, *size], extra)
        if line["status"] != "match":
            raise Stop(line["status"], "the fixture could not be loaded")
        checksum = line.get("checksum")
        if (line.get("rows") != rows or not isinstance(checksum, str)
                or not re.fullmatch(r"[0-9a-f]{64}", checksum)):
            raise Stop("unfinished", "the fixture load did not report its row count and checksum")
        return checksum

    def aa_groups(self):
        """Instruction 5: 30 A/A pairs, judged as three groups of 10, and p99 also over all 30."""
        calibration, groups = {"host": "dry" if self.dry else self.host, "groups": []}, []
        for number in range(1, GROUPS + 1):
            name = f"aa-group-{number}"
            line, record = self.harness(name, "BM-00", *self.short())
            compared = self.compare(f"{name}-compare", self.folders[name])
            groups.append((name, line["status"], record.get("note"), compared))
            calibration["groups"].append({"run_id": record.get("run_id"), "harness": line["status"],
                                          "note": record.get("note"), "verdict": compared.get("verdict"),
                                          "metrics": compared.get("metrics")})
            self.write("calibration.json", calibration)
            if "mismatch" in (line["status"], compared["status"]):
                self.miss(f"BM-00.a {name}: A/A runs show a difference", record)
        every = self.compare("aa-all-compare", *(self.folders[name] for name, *_ in groups))
        calibration["all_pairs"] = {"verdict": every.get("verdict"), "metrics": every.get("metrics")}
        self.write("calibration.json", calibration)
        if every["status"] == "mismatch":
            self.miss("BM-00.a: the 30 A/A pairs show a difference", every)
        if self.dry:
            return
        over_all = (every.get("metrics") or {}).get(P99, {}).get("half_width")
        reduce = "reduce the noise first, S002 waits"
        advice = (f"p99 reaches 3% only over all 30 pairs: {reduce}, or lower the plan to 2.1 points in review"
                  if over_all is not None and over_all <= LIMITS[P99] else reduce)
        for name, status, note, compared in groups:
            def explained(wide, status=status, note=note, compared=compared):
                if wide:
                    return status == "match" or str(note).startswith("half-width over the limit")
                return status == "match" and compared["status"] == "match"
            self.judge(name, compared, explained, advice)
        self.judge("all 30 pairs", every, lambda wide: bool(wide) or every["status"] == "match", reduce)

    def judge(self, name, compared, explained, advice):
        """`no difference` inside every limit. Only a 1% half-width may be missed."""
        got = compared.get("metrics") or {}
        if set(got) != SHOWN:
            self.open.append(f"{name}: not all six values were compared")
            return
        wide = [m for m, limit in LIMITS.items() if got[m]["half_width"] > limit]
        off = [m for m, limit in LIMITS.items()
               if not got[m]["low"] <= 0 <= got[m]["high"]  # a noisy metric may miss its width, never zero
               or m not in wide and not -limit <= got[m]["low"] <= got[m]["high"] <= limit]
        if P99 in wide:
            self.open.append(f"{name}: p99 misses 3%: {advice}")
        elif off or not explained(wide):
            self.open.append(f"{name}: not 'no difference': {off or compared.get('verdict')}")
        elif wide:
            self.summary["notes"].append(f"{name}: only the 1% part of BM-00.a is missed: "
                                         "BM-02.b and BM-02.e start with 30 pairs everywhere")

    def pin(self, cpus, extra):
        self.sql("pin", PIN.format(cpus=",".join(cpus)), extra)

    def side_by_side(self):
        """Instruction 6: 30 A/A pairs with both servers at once on separate cores, sides swapped."""
        if not self.beside:  # only a dry run starts without the second server
            self.open.append("the side-by-side pairs were not run: no second server")
            return
        if self.load() != self.load(SECOND):
            self.kind = "correctness"
            raise Stop("mismatch", "the side-by-side fixtures have different checksums")
        cores = sorted(set(filter(None, json.loads(self.sql("cores", CORES)))),
                       key=lambda threads: int(re.split("[,-]", threads)[0]))
        if len(cores) < 2:
            raise Stop("unfinished", "the measured host has one core")
        try:
            # Half of the physical cores each, with all threads of a core on one side.
            self.pin(cores[:len(cores) // 2], None)
            self.pin(cores[len(cores) // 2:], SECOND)
            line, record = self.harness("side-by-side", "BM-00", "--beside", PORT, *self.short())
        finally:
            run_error = sys.exception()
            restore_error = None
            for server in (None, SECOND):
                try:
                    self.pin(cores, server)
                except BaseException as error:
                    self.summary["notes"].append(f"restoring server affinity: {error}")
                    if restore_error is None:
                        restore_error = error
            if run_error is None and restore_error is not None:
                raise restore_error
        compared = self.compare("side-by-side-compare", self.folders["side-by-side"])
        calibration = json.loads((self.stage / "calibration.json").read_text(encoding="utf-8"))
        got, sequential = compared.get("metrics") or {}, calibration["all_pairs"]["metrics"] or {}
        usable = line["status"] == compared["status"] == "match" and set(got) == BESIDE_METRICS
        calibration["side_by_side"] = {
            "run_id": record.get("run_id"), "verdict": compared.get("verdict"), "metrics": got,
            # Narrower than the same 30 pairs in turn. Only then may mean time and CPU use this form.
            "steadier": {m: usable and m in sequential
                         and got[m]["half_width"] < sequential[m]["half_width"] for m in got}}
        self.write("calibration.json", calibration)
        if "mismatch" in (line["status"], compared["status"]):
            self.miss("side by side, the A/A runs show a difference", record)
        if not usable:
            self.open.append("side by side: no usable comparison of mean commit time and CPU per commit")

    def bm00b(self):
        if not super().bm00b():
            return
        if self.local or self.host == accept.REDUCED:
            return
        # The demonstration of the card: `compare` must fail the injected delay too.
        status = self.compare("bm00b-delay-compare", self.folders["bm00b-delay-01"])["status"]
        if self.dry or status == "mismatch":
            return
        if status == "match":
            self.miss("compare shows no difference for the injected delay", {})
            return
        self.open.append("compare does not decide on the injected delay")

    def interrupted(self):
        """The card: "The partial record is marked failed and stays in the denominator."

        One run beyond those that are judged is killed. It is never replaced or removed and
        is counted in `runs`.
        """
        entry = {"name": "interrupted", "status": "stopped", "interrupted": True}
        self.summary["runs"].append(entry)
        before = set(self.run_folders())
        try:
            out = self.interrupt(self.bench("run", "BM-00", "--profile", "P0", "--host",
                                            self.bench_host(), "--database", DATABASE, *self.short()),
                                 self.env, self.root)
            (self.stage / "logs" / "interrupted.log").write_text(self.scrub(out), encoding="utf-8")
            new = [f for f in self.run_folders() if f not in before]
            if len(new) != 1:
                raise Stop("unfinished", f"the interrupted run left {len(new)} run folders")
            entry["run_id"] = new[0].name
            if (new[0] / "run.json").exists():
                raise Stop("unfinished", "the run ended before it could be interrupted")
            states = [json.loads((new[0] / f"record-{side}.json").read_text(encoding="utf-8"))["state"]
                      for side in "ab"]
            status = self.compare("interrupted-compare", new[0])["status"]
            if states != ["failed", "failed"] or status != "inconclusive":
                raise Stop("mismatch", f"the interrupted run reads {states} and compares as {status}")
            entry["status"] = "failed"
        finally:
            self.collect()

    def previous_build(self):
        """The card's undo: without the comparison command, K01 and K02 of the previous build still hold.

        K15 is first due at S007.
        """
        with tempfile.TemporaryDirectory(prefix="tyn-previous-") as temporary:
            tree = Path(temporary) / "tree"
            self.ask("previous-build-add", ["git", "worktree", "add", "--detach", tree, accept.PREVIOUS["revision"]])
            try:
                for case in ("K01", "K02"):
                    line = self.tool(f"previous-{case}", [self.py, "-B", tree / "tools/oracle/check.py", case.lower()])
                    if line["status"] != "match":
                        raise Stop(line["status"], f"the previous build does not hold {case}")
            finally:
                self.ask("previous-build-remove", ["git", "worktree", "remove", "--force", tree])
        self.summary["previous_build"] = {**accept.PREVIOUS, "cases": ["K01", "K02"],
                                          "not_due": {"K15": "S007"}}

    def record_writing(self):
        """The component limit of the card: writing the run record adds under 1 ms per run.

        The digest of the raw samples is made outside the timed section and is not part of it.
        """
        if self.dry:
            return
        if not self.costs or None in self.costs:
            self.open.append("the time of record writing was not measured")
            return
        write = self.summary["record_writing_ms"] = max(self.costs)
        if write >= 1:
            self.open.append(f"record writing adds {write:.1f} ms per run, the limit is 1 ms")

    def undo(self):
        if self.beside:
            self.sql("drop-second-database", f'DROP DATABASE IF EXISTS "{DATABASE}" WITH (FORCE)', SECOND)
            if left := self.sql("second-left-over", accept.LEFT, SECOND):
                raise Stop("mismatch", f"undo left on the second server: {left}")
        super().undo()

    STEPS = (load, Accept.cases, aa_groups, side_by_side, bm00b, interrupted, record_writing, previous_build, undo)
    LOCAL_STEPS = (load, Accept.cases, bm00b, interrupted, previous_build, undo)
    TIMING_STEPS = ("aa_groups", "side_by_side", "record_writing")


if __name__ == "__main__":
    sys.exit(accept.main(sys.argv[1:], S001))
