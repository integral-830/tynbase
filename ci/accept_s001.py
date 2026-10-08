#!/usr/bin/env python3
"""The S001 run on the measurement hosts. It runs on the load host.

Usage: ci/run accept S001 --host H1 --host-facts <file>
       ci/run accept S001 --dry-run

The preflight, the evidence folders and the fault detection are those of ci/accept.py.
"""
import contextlib
import json
import os
import signal
import subprocess
import sys
import tempfile
import time

import accept
from accept import DATABASE, Accept, Stop

GROUPS = 3
P99 = "commit_p99_us"
# The half-width limits of BM-00.a, under the names `compare` uses.
LIMITS = {P99: 0.03, "commit_mean_us": 0.01, "commit_p50_us": 0.01, "cpu_us_per_commit": 0.01}
# The record must show each of these with its spread.
SHOWN = {*LIMITS, "commit_p95_us", "log_bytes_per_commit"}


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
        # Every timed run that was started, also the interrupted and the stopped ones.
        self.summary["runs"] = []

    def harness(self, name, benchmark, *options):
        entry = {"name": name, "status": "stopped"}
        self.summary["runs"].append(entry)
        line, record = super().harness(name, benchmark, *options)
        entry.update(run_id=record.get("run_id"), status=line["status"])
        folder = self.root / line["run_dir"]
        self.folders[name] = self.stage / "bench" / folder.name if self.dry else folder  # see collect()
        return line, record

    def compare(self, name, folder):
        return self.tool(name, self.bench("compare", folder / "record-a.json", folder / "record-b.json"))

    def load(self):
        size = ["--rows", "10000"] if self.dry else ["--full"]
        line = self.tool("load", [self.py, "-B", "fixtures/orders/generate.py", "--database", DATABASE, *size])
        if line["status"] != "match":
            raise Stop(line["status"], "the fixture could not be loaded")

    def aa_groups(self):
        calibration = {"host": "dry" if self.dry else "H1", "groups": []}
        for number in range(1, GROUPS + 1):
            name = f"aa-group-{number}"
            line, record = self.harness(name, "BM-00", *self.short())
            compared = self.compare(f"{name}-compare", self.folders[name])
            calibration["groups"].append({"run_id": record.get("run_id"), "harness": line["status"],
                                          "note": record.get("note"), "verdict": compared.get("verdict"),
                                          "metrics": compared.get("metrics")})
            self.write("calibration.json", calibration)
            if "mismatch" in (line["status"], compared["status"]):
                raise Stop("mismatch", f"BM-00.a {name}: A/A runs show a difference")
            if not self.dry:
                self.judge_group(name, line, record, compared.get("metrics") or {})

    def judge_group(self, name, line, record, got):
        """`no difference` inside every limit. Only a 1% half-width may be missed."""
        if set(got) != SHOWN:
            self.open.append(f"{name}: not all six values were compared: {record.get('note')}")
            return
        wide = [m for m, limit in LIMITS.items() if got[m]["half_width"] > limit]
        off = [m for m, limit in LIMITS.items()
               if m not in wide and not -limit <= got[m]["low"] <= 0 <= got[m]["high"] <= limit]
        explained = (line["status"] == "match"
                     or bool(wide) and str(record.get("note")).startswith("half-width over the limit"))
        if P99 in wide:
            self.open.append(f"{name}: p99 misses 3%: reduce the noise first, S002 waits")
        elif off or not explained:
            self.open.append(f"{name}: not 'no difference': {off or record.get('note')}")
        elif wide:
            self.summary["notes"].append(f"{name}: only the 1% part of BM-00.a is missed: "
                                         "BM-02.b and BM-02.e start with 30 pairs everywhere")

    def side_by_side_not_run(self):
        """Instruction 6 of the step card. The harness loads one side at a time on one server."""
        self.open.append("the 30 side-by-side pairs with swapped cores were not run: "
                         "tynbase-bench cannot run both servers at once or pin and swap cores")

    def bm00b(self):
        super().bm00b()
        # The demonstration of the card: `compare` must fail the injected delay too.
        status = self.compare("bm00b-delay-compare", self.folders["bm00b-delay-01"])["status"]
        if self.dry or status == "mismatch":
            return
        if status == "match":
            raise Stop("mismatch", "compare shows no difference for the injected delay")
        self.open.append("compare does not decide on the injected delay")

    def interrupted(self):
        """One run is killed on purpose. Its partial record says failed and stays in the count."""
        entry = {"name": "interrupted", "status": "stopped", "interrupted": True}
        self.summary["runs"].append(entry)
        before = set(self.run_folders())
        try:
            out = self.interrupt(self.bench("run", "BM-00", "--profile", "P0", "--host",
                                            "dry" if self.dry else "H1", "--database", DATABASE, *self.short()),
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

    STEPS = (load, Accept.cases, aa_groups, side_by_side_not_run, bm00b, interrupted, Accept.undo)


if __name__ == "__main__":
    sys.exit(accept.main(sys.argv[1:], S001))
