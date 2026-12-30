#!/usr/bin/env python3
"""Everything S000 needs from the measurement hosts, in order. It runs on the load host.

Usage: ci/run accept S000 --host H1 --host-facts <file>
       ci/run accept S000 --dry-run

The PG* variables name the server on the measured host. See docs/host.md.
A dry run uses any server, small tables and short runs. It is not evidence and cannot pass.
"""
import argparse
import datetime
import hashlib
import json
import os
import platform
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "fixtures" / "orders"))
sys.path.insert(0, str(ROOT / "ci"))
from device import REDUCED_MARK, REHEARSAL_MARK  # noqa: E402
from generate import FULL_ROWS  # noqa: E402
from host_setup import CPU_LATENCY_CHECK, cpu_latency_is_zero  # noqa: E402

TOOL = "tyn-accept/1"
EXIT = {"match": 0, "mismatch": 1, "usage": 2, "inconclusive": 3, "unfinished": 4}
CASES = [f"k{n:02}" for n in range(1, 21)]
# What the facts file of the measured host must show for the dataset under the server.
DATASET = [f"tyn/stock\t{name}\t{value}\t" for name, value in
           (("recordsize", "16K"), ("compression", "lz4"), ("sync", "standard"), ("direct", "disabled"))]
DATABASE = "tyn_accept"
LOADS, INJECTIONS = 30, 10
REDUCED = "H1-reduced"
# A small measured host that runs the timing checks too. A timing limit it misses decides nothing.
SMALL = "H1-S"
# Every measured host smaller than H1 that runs the timing checks: the vCPUs and visible GiB it needs at least.
SMALL_HOSTS = {SMALL: (4, 30), "H1-8": (8, 60)}
# What a reduced host leaves out. Each stays owed on H1.
NOT_MEASURED = {"BM-00.a": "A/A noise", "BM-00.b delay": "detection of the injected 10% slowdown"}
METRICS = {"commit_p99", "commit_mean", "commit_median", "cpu_per_commit"}
SERVER = ("SELECT json_build_object('version', current_setting('server_version'), "
          "'fsync', current_setting('fsync'), 'prepared', current_setting('max_prepared_transactions'), "
          # Only whether the two differ: results must hold no host address.
          "'other_host', coalesce(inet_client_addr() <> inet_server_addr(), false), "
          "'settings', (SELECT json_object_agg(name, setting) FROM pg_settings "
          "WHERE source <> 'default' AND name <> 'listen_addresses'))")
LEFT = ("SELECT datname FROM pg_database WHERE datname LIKE 'tyn\\_%' "
        "UNION ALL SELECT rolname FROM pg_roles WHERE rolname LIKE 'tyn\\_%'")
CPU_LATENCY_SQL = "SELECT encode(pg_read_binary_file('/dev/cpu_dma_latency', 0, 4, true), 'hex')"


# Read on the measured host: what it runs, and who may log in without a password.
HOST = ("SELECT json_build_object("
        "'kernel', rtrim(pg_read_file('/proc/sys/kernel/osrelease'), E'\\n'), "
        "'zfs', rtrim(pg_read_file('/sys/module/zfs/version'), E'\\n'), "
        "'on_pool', EXISTS (SELECT 1 FROM regexp_split_to_table(pg_read_file('/proc/mounts'), E'\\n') AS m "
        "WHERE split_part(m, ' ', 1) = 'tyn/stock' AND split_part(m, ' ', 3) = 'zfs' "
        "AND starts_with(current_setting('data_directory'), split_part(m, ' ', 2) || '/')), "
        "'open_logins', (SELECT count(*) FROM pg_hba_file_rules "
        "WHERE auth_method IS DISTINCT FROM 'scram-sha-256' AND NOT coalesce(auth_method = 'trust' "
        "AND type = 'host' AND netmask = '255.255.255.255' AND database = ARRAY['/^tyn_oracle_'] "
        "AND user_name <@ ARRAY['tyn_writer', 'tyn_other'], false)), "
        "'strong_roles', (SELECT count(*) FROM pg_roles r WHERE r.rolname IN ('tyn_writer', 'tyn_other') "
        "AND (r.rolsuper OR r.rolcreaterole OR r.rolcreatedb OR r.rolreplication OR r.rolbypassrls "
        "OR EXISTS (SELECT 1 FROM pg_auth_members m WHERE m.member = r.oid))))")


class Stop(Exception):
    def __init__(self, status, what):
        super().__init__(what)
        self.status = status


# shortcut: no time limit of its own. The tools end a hung statement, and the operator watches the window.
def system(cmd, env, cwd):
    done = subprocess.run(cmd, cwd=cwd, env=env, capture_output=True, text=True, errors="replace")
    return done.returncode, done.stdout, done.stderr


def seal(folder):
    """Write SHA256SUMS over every file below the folder, in the form `sha256sum -c` reads."""
    files = sorted(p for p in folder.rglob("*") if p.is_file() and p != folder / "SHA256SUMS")
    (folder / "SHA256SUMS").write_text("".join(
        f"{hashlib.sha256(p.read_bytes()).hexdigest()}  {p.relative_to(folder).as_posix()}\n" for p in files))


def small_host_size(facts, host=SMALL):
    """H1-S has 32 GiB installed and H1-8 has 64. Linux may reserve some of it at boot."""
    least_cpus, least_gib = SMALL_HOSTS[host]
    cpus = re.search(r"^CPU\(s\):[ \t]+([0-9]+)[ \t]*$", facts, re.MULTILINE)
    memory = re.search(r"^Mem:[ \t]+([0-9]+)[ \t]", facts, re.MULTILINE)
    return bool(cpus and memory and int(cpus[1]) >= least_cpus and int(memory[1]) >= least_gib * 2**30)


class Accept:
    STEP = "S000"  # names the folder of the results; ci/accept_s001.py changes it

    LOCAL_STEPS = ()  # steps that need only a PostgreSQL server: no host setup, ZFS or load host
    local = False

    def __init__(self, root=ROOT, dry=False, run=system, python_version=platform.python_version(), local=False):
        self.root, self.dry, self.run, self.python_version = root, dry, run, python_version
        self.local = local
        attempt = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
        self.attempt = f"{attempt}-{os.getpid()}"
        self.stage = root / "target" / "ci" / "accept" / self.attempt
        self.results = root / "bench" / "results"
        self.py = sys.executable
        # The harness starts `python3`, which must be the interpreter that runs this file.
        self.env = {**os.environ, "PATH": f"{Path(sys.executable).parent}{os.pathsep}{os.environ['PATH']}"}
        if not dry:
            self.env.pop("TYN_PG_ANY_VERSION", None)
        self.calls, self.open, self.seen, self.sha = 0, [], set(), None
        self.summary = {"tool": TOOL, "attempt": self.attempt, "evidence": not dry, "steps": [], "notes": []}

    # Running commands

    def scrub(self, text):
        """Results hold neither the server address nor the password."""
        for name, mark in (("PGHOST", "<server>"), ("PGPASSWORD", "<password>")):
            if value := self.env.get(name):
                text = text.replace(value, mark)
        return text

    def call(self, name, cmd, extra=None):
        cmd = [str(c) for c in cmd]
        self.calls += 1
        print(f"accept: {name}", flush=True)
        code, out, err = self.run(cmd, {**self.env, **(extra or {})}, self.root)
        out_kept, err_kept = self.scrub(out), self.scrub(err)  # error texts of psql name the server
        (self.stage / "logs").mkdir(parents=True, exist_ok=True)
        (self.stage / "logs" / f"{self.calls:03}-{name}.log").write_text(
            f"$ {' '.join(cmd)}\nexit {code}\n--- stdout\n{out_kept}--- stderr\n{err_kept}", encoding="utf-8")
        return code, out, err

    def ask(self, name, cmd, extra=None):
        """Output of a command that must succeed."""
        code, out, err = self.call(name, cmd, extra)
        if code:
            raise Stop("unfinished", f"{name} ended with {code}: {self.scrub(err.strip())[-300:]}")
        return out.strip()

    def sql(self, name, text, extra=None):
        return self.ask(name, ["psql", "-XqAtw", "-v", "ON_ERROR_STOP=1", "-c", text], extra)

    def tool(self, name, cmd, extra=None):
        """The last line of a tool, accepted only if the exit code and status agree."""
        code, out, err = self.call(name, cmd, extra)
        try:
            line = json.loads(out.strip().splitlines()[-1])
            agreed = EXIT[line["status"]] == code
        except (IndexError, KeyError, TypeError, ValueError):
            agreed = False
        if not agreed:
            raise Stop("unfinished", f"{name} gave exit {code} without a matching result: {self.scrub(err.strip())[-300:]}")
        return line

    def run_folders(self):
        """Run folders of the harness. Paired runs keep their run records under S001."""
        return sorted([*self.results.glob("S000/*"), *self.results.glob("S001/*")])

    def collect(self):
        """Seal each new run folder. A dry run takes it out of bench/results."""
        for folder in self.run_folders():
            if folder in self.seen:
                continue
            if self.dry:
                (self.stage / "bench").mkdir(parents=True, exist_ok=True)
                shutil.move(folder, self.stage / "bench" / folder.name)
            else:
                self.seen.add(folder)
                seal(folder)

    def bench(self, *arguments):
        profile = [] if self.dry else ["--release"]
        return ["cargo", "run", "-q", "--locked", *profile, "-p", "tyn-bench", "--", *arguments]

    def harness(self, name, benchmark, *options):
        """One harness run. Returns its last line and its record from run.json."""
        paired = benchmark == "BM-00" and "wrong-row" not in options
        home = self.results / ("S001" if paired else "S000")
        try:
            line = self.tool(name, self.bench("run", benchmark, "--profile", "P0", "--host",
                                              self.bench_host(), "--database", DATABASE, *options))
            folder = self.root / line["run_dir"] if line.get("run_dir") else None
            if folder is None or folder.parent != home:
                raise Stop(line["status"] if line["status"] in ("usage", "unfinished") else "unfinished",
                           f"{name}: no run folder, {line.get('note')}")
            record = json.loads((folder / "run.json").read_text(encoding="utf-8"))
        finally:
            self.collect()
        if line["status"] in ("usage", "unfinished"):
            raise Stop(line["status"], f"{name}: {record.get('note')}")
        if record.get("status") != line["status"]:
            raise Stop("unfinished", f"{name}: run.json and the last line disagree")
        if not (self.dry or self.local):
            if record.get("shortened") is not False or record.get("not_evidence") != []:
                # Such a run can show neither a pass nor a fault.
                raise Stop("inconclusive", f"{name}: the record says it is not evidence: "
                                       f"{record.get('not_evidence') or record.get('note')}")
        if not self.dry:
            if record.get("versions", {}).get("git_sha") != self.sha:
                raise Stop("mismatch", f"{name}: the run is not of the checked-out commit")
        return line, record

    def write(self, name, value):
        self.stage.mkdir(parents=True, exist_ok=True)
        (self.stage / name).write_text(json.dumps(value, indent=1) + "\n", encoding="utf-8")

    # Before anything is changed

    def cpu_latency(self):
        code, output, _ = self.call("load-cpu-latency", CPU_LATENCY_CHECK)
        load = code == 0 and cpu_latency_is_zero(output)
        try:
            measured = self.sql("measured-cpu-latency", CPU_LATENCY_SQL) == "00000000"
        except Stop:
            measured = False
        self.summary["cpu_dma_latency_zero"] = {"load": load, "measured": measured}
        return [f"the {role} host does not hold a zero CPU latency request"
                for role, held in (("load", load), ("measured", measured)) if not held]

    def preflight(self, host, facts):
        """Every reason against starting. A dry run starts anyway and records them."""
        if self.local:
            return self.local_preflight()
        try:
            server = json.loads(self.sql("server", SERVER))
        except Stop as stop:  # no server at the start is a missing prerequisite
            raise Stop("usage", str(stop)) from None
        self.summary["server"] = server
        pins = tomllib.loads((ROOT / "versions.toml").read_text())
        try:
            measured = json.loads(self.sql("measured-host", HOST))
        except Stop:  # not Linux, or no ZFS: one reason among the others
            measured = {}
        self.summary["measured_host"] = measured
        self.sha = self.ask("git-head", ["git", "rev-parse", "HEAD"])
        dirty = self.ask("git-status", ["git", "status", "--porcelain", "--untracked-files=all", "--", ".",
                                        ":(exclude)bench/results", ":(exclude)tests/results"])
        rustc = self.ask("rustc", ["rustc", "-V"]).split()
        stated = facts.read_text(errors="replace") if facts and facts.is_file() else ""
        checks = {
            "--host must be H1": host in ("H1", *SMALL_HOSTS, REDUCED),
            "--host H1 names a full host, and these facts are of a reduced one":
                not (host == "H1" and REDUCED_MARK in stated),
            "--host H1-reduced needs a host set up with --reduced": host != REDUCED or REDUCED_MARK in stated,
            **{f"--host {name} needs a host set up with --reduced": host != name or REDUCED_MARK in stated
               for name in SMALL_HOSTS},
            **{f"{name} requires at least {cpus} vCPU and {gib} GiB visible RAM in the measured host facts":
                   host != name or small_host_size(stated, name) for name, (cpus, gib) in SMALL_HOSTS.items()},
            "--host-facts must name the facts file of the measured host":
                bool(facts) and facts.is_file() and facts.stat().st_size > 0,
            "the tree has changes": not dirty,
            f"Python is {self.python_version}, not the pin": self.python_version == pins["python"]["version"],
            "rustc is not the pin": rustc[1:2] == [pins["rust"]["version"]],
            f"the server is {server['version']}, not the pin":
                server["version"].split()[0] == pins["postgresql"]["version"],
            "fsync is not on": server["fsync"] == "on",
            "max_prepared_transactions is 0": server["prepared"] != "0",
            "the load must come from another host: connect to the server's network address":
                server["other_host"] is True,
            "the server's kernel, ZFS version and login rules cannot be read": bool(measured),
            "the server's data is not on the dataset tyn/stock": measured.get("on_pool") is True,
            "this host was set up for a rehearsal":
                not (facts and facts.is_file() and REHEARSAL_MARK in facts.read_text(errors="replace")),
            "the facts file does not show the dataset settings":
                bool(facts) and facts.is_file() and all(line in facts.read_text(errors="replace") for line in DATASET),
            f"the server kernel is {measured.get('kernel')}, not the pin":
                measured.get("kernel") == pins["kernel"]["release"],
            f"ZFS is {measured.get('zfs')}, not the pin":
                str(measured.get("zfs")).split("-")[0] == pins["zfs"]["version"],
            "a login other than the two case roles works without a password": measured.get("open_logins") == 0,
            "a case role has rights on the server": measured.get("strong_roles") == 0,
        }
        self.summary["sha"] = self.sha
        against = [reason for reason, good in checks.items() if not good]
        if host in ("H1", *SMALL_HOSTS):
            against.extend(self.cpu_latency())
        if self.dry:  # a rehearsal on real hosts shows here what a real run would refuse
            self.summary["would_refuse"] = against
            return []
        return against

    def local_preflight(self):
        """The pins that decide correctness. The host setup is not one of them."""
        server = self.summary["server"] = json.loads(self.sql("server", SERVER))
        pins = tomllib.loads((ROOT / "versions.toml").read_text())
        self.sha = self.summary["sha"] = self.ask("git-head", ["git", "rev-parse", "HEAD"])
        dirty = self.ask("git-status", ["git", "status", "--porcelain", "--untracked-files=all", "--", ".",
                                        ":(exclude)bench/results", ":(exclude)tests/results"])
        rustc = self.ask("rustc", ["rustc", "-V"]).split()
        checks = {
            "the tree has changes": not dirty,
            f"Python is {self.python_version}, not the pin": self.python_version == pins["python"]["version"],
            "rustc is not the pin": rustc[1:2] == [pins["rust"]["version"]],
            f"the server is {server['version']}, not the pin":
                server["version"].split()[0] == pins["postgresql"]["version"],
        }
        return [reason for reason, good in checks.items() if not good]

    def bench_host(self):
        return "dry" if self.dry or self.local else self.host

    # The steps, in order

    def loads(self):
        line, record = self.harness("fixture-load", "fixture-load", *(["--seconds", "1"] if self.dry else []))
        if line["status"] == "mismatch":
            raise Stop("mismatch", "the loads gave different checksums")
        if not self.dry and (line["status"], record.get("loads"), record.get("rows")) != ("match", LOADS, FULL_ROWS):
            raise Stop("mismatch", "not 30 equal loads of 1 GiB")

    def cases(self):
        """K01 to K20 through the checker only. BM-01.c is counted from the same runs."""
        result = {"budget": "BM-01.c", "host": self.host or "dry", "due": len(CASES),
                  "correct": 0, "false_passes": 0, "cases": []}
        for case in CASES:
            line = self.tool(case, [self.py, "-B", "tools/oracle/check.py", case])
            record = json.loads((ROOT / "fixtures" / "kcases" / f"{case}.json").read_text(encoding="utf-8"))
            want = [(run["verdict"], run["reason"]) for run in record["runs"]]
            got = [(run.get("verdict"), run.get("reason")) for run in line.get("runs", [])]
            right = line["status"] == "match" and got == want
            result["correct"] += right
            result["false_passes"] += sum(g[0] == "PASS" and w[0] != "PASS" for g, w in zip(got, want))
            result["cases"].append(line)
            self.write("bm01c.json", result)
            if not right:
                status = line["status"] if line["status"] in ("usage", "unfinished") else "mismatch"
                raise Stop(status, f"{case}: wrong or missing verdict")

    def scripts(self):
        """Each case script writes what its record says. Some cases name no keys, so the verdict cannot show it."""
        for case in CASES:
            line = self.tool(f"audit-{case}", [self.py, "-B", "tools/oracle/check.py", "audit", case])
            if line["status"] != "match":
                status = line["status"] if line["status"] in ("usage", "unfinished") else "mismatch"
                raise Stop(status, f"{case}: the script does not write what its record says")

    def broken_k02(self):
        line = self.tool("broken-k02", [self.py, "-B", "tools/oracle/check.py", "audit", "k02", "--script",
                                        "fixtures/kcases/broken/k02.sql"])
        if (line["status"], line.get("detected")) != ("mismatch", ["script_writes"]):
            status = line["status"] if line["status"] in ("usage", "unfinished") else "mismatch"
            raise Stop(status, "the damaged K02 was not rejected")

    def server_test(self, name, test):
        """One checker test on a throwaway server of its own, which it may stop."""
        code, _, err = self.call(name, [self.py, "-B", "ci/with_postgres.py", self.py, "-B", "-m", "unittest",
                                        f"dbtest_check.Server.{test}"], {"PYTHONPATH": "tools/oracle"})
        if code:
            raise Stop("mismatch" if code == 1 else "unfinished", f"{name} failed: {self.scrub(err.strip())[-300:]}")

    def killed_server(self):
        self.server_test("killed-server", "test_stopped_server_is_unfinished")

    def truncated_export(self):
        self.server_test("truncated-export", "test_truncated_export_is_refused")

    def short(self):
        return ["--pairs", "2", "--seconds", "1"] if self.dry or self.local else []

    def miss(self, what, record):
        """A missed timing limit. Wrong rows or checksums are a mismatch on every host."""
        if {"wrong_row", "checksum"} & set(record.get("detected", [])):
            self.kind = "correctness"
            raise Stop("mismatch", what)
        if self.host not in SMALL_HOSTS:
            raise Stop("mismatch", what)
        self.open.append(f"{what}. Not decided on {self.host}, repeat on H1")

    def bm00a(self):
        line, record = self.harness("bm00a", "BM-00", *self.short())
        if line["status"] == "mismatch":
            self.miss("BM-00.a: A/A runs show a difference", record)
            return
        if line["status"] == "match" or self.dry:
            return
        metrics = {m["name"]: m for m in record.get("metrics", [])}
        only_small = (str(record.get("note")).startswith("half-width over the limit")
                      and set(metrics) == METRICS
                      and all(m["ratio_low"] <= 1 <= m["ratio_high"] for m in metrics.values())
                      and any(m["half_width"] > m["limit"] for n, m in metrics.items() if n != "commit_p99")
                      and all(
                          1 - m["limit"] <= m["ratio_low"] <= m["ratio_high"] <= 1 + m["limit"]
                          or n != "commit_p99" and m["half_width"] > m["limit"]
                          for n, m in metrics.items()))
        if only_small:
            self.summary["notes"].append("only the 1% part of BM-00.a is missed: later tests start with 30 pairs")
        else:
            self.open.append(f"BM-00.a: {record.get('note')}")

    def bm00b(self):
        """Count from run.json and return False if saturation prevents judging the delay."""
        untimed = self.local or self.host == REDUCED
        counts = {"budget": "BM-00.b", "wrong_row": [], "delay": "not measured" if untimed else []}
        counts["host"] = "postgres" if self.local else self.host or "dry"
        injections = (("wrong_row", "wrong-row"), ("delay", "delay:0.10"))
        # The wrong row is a correctness check. The delay is a timing check, which some runs leave out.
        for name, inject in injections[:1] if untimed else injections:
            if name == "delay":
                self.kind = "timing"
            # A wrong-row run takes no timing options.
            options = [] if name == "wrong_row" else self.short()
            for number in range(1, INJECTIONS + 1):
                line, record = self.harness(f"bm00b-{name}-{number:02}", "BM-00", "--inject", inject, *options)
                found = line["status"] == "mismatch" and name in record.get("detected", [])
                item = {"run_id": record.get("run_id"), "detected": found}
                note = record.get("note")
                saturated = (name == "delay" and not self.dry and line["status"] == "inconclusive"
                             and note == "more than 0.1% of the requests were skipped")
                if saturated:
                    item.update(status="inconclusive", note=note)
                counts[name].append(item)
                self.write("bm00b.json", counts)
                if saturated:
                    self.open.append(f"BM-00.b: delay run {number} inconclusive: {note}")
                    return False
                # A run of one second is too thin to have to find the delay.
                if not found and not (self.dry and name == "delay"):
                    if name == "wrong_row":
                        raise Stop("mismatch", f"BM-00.b: {name} missed in run {number}")
                    self.miss(f"BM-00.b: {name} missed in run {number}", record)
                    break
        return True

    def undo(self):
        self.sql("drop-database", f'DROP DATABASE IF EXISTS "{DATABASE}" WITH (FORCE)')
        left = self.sql("left-over", LEFT)
        if left:
            raise Stop("mismatch", f"undo left: {left}")

    STEPS = (loads, scripts, cases, broken_k02, killed_server, truncated_export, bm00a, bm00b, undo)
    TIMING_STEPS = ("bm00a",)
    late = None  # a timing stop that waits for the correctness steps
    kind = "correctness"  # what the running step judges; its open items and stops count there

    def skips(self, host, step):
        if self.local:
            return step not in self.LOCAL_STEPS
        return host == REDUCED and step is Accept.bm00a

    def run_steps(self, host, found):
        """Run the steps. A stop in a timing step is returned at the end, so the correctness steps still run."""
        late = self.late = None
        for step in self.STEPS:
            if self.skips(host, step):
                continue
            if late and step.__name__ in self.TIMING_STEPS:
                continue  # a later timing step reads what the stopped one should have left
            entry = {"step": step.__name__, "done": False}
            self.summary["steps"].append(entry)
            planned = self.kind = "timing" if step.__name__ in self.TIMING_STEPS else "correctness"
            opened = len(self.open)
            gap = {"correctness": "pending", "timing": "inconclusive"}
            try:
                step(self)
                entry["done"] = True
                state = gap[self.kind] if len(self.open) > opened else "match"
            except Stop as stop:
                state = "mismatch" if stop.status == "mismatch" else gap[self.kind]
                if self.kind != "timing":
                    found[self.kind].append(state)
                    if late and late.status == "mismatch":
                        raise late from stop
                    raise
                if not late or stop.status == "mismatch":
                    late = self.late = stop
            if planned != self.kind:
                found[planned].append("match")  # that part of the step was complete
            found[self.kind].append(state)
            self.write("accept.json", self.summary)
        return late

    def due(self, host):
        return sum(not self.skips(host, step) for step in self.STEPS)

    def accept(self, host=None, facts=None):
        """Run everything and return the status. A dry run can never return `match`."""
        self.seen = set(self.run_folders())
        self.host = host
        scope = {}
        if host == REDUCED:  # said in every result, so that it is never read as a pass on H1
            scope = {"host": REDUCED, "scope": "correctness-only", "not_measured": NOT_MEASURED}
            self.summary.update(scope)
        elif self.local:
            scope = {"host": "postgres", "scope": "correctness-only", "not_measured": "every timing limit"}
            self.summary.update(scope)
        elif host in SMALL_HOSTS:
            scope = {"host": host, "scope": "small-host"}
            self.summary.update(scope)
        status, problem, started, finished = "match", None, False, False
        found = {"correctness": [], "timing": []}
        try:
            against = self.preflight(host, facts)
            if against:
                raise Stop("usage", "; ".join(against))
            started = True
            if facts:
                shutil.copyfile(facts, self.stage / "host-facts.txt")
            late = self.run_steps(host, found)
            finished = True
            if late:
                status, problem = late.status, str(late)
        except Stop as stop:
            status, problem = stop.status, str(stop)
        except BaseException as error:  # never a verdict
            status, problem = "unfinished", f"{type(error).__name__}: {error}"
            if self.late and self.late.status == "mismatch":  # what was already found stays found
                status, problem = "mismatch", f"{self.late}; then {problem}"
        if status == "match" and (self.open or self.dry or self.local):
            status, problem = "inconclusive", "; ".join(self.open) or (
                "a dry run is not evidence" if self.dry else "no timing limit was measured")
        if problem:
            problem = self.scrub(problem)
        ran = [entry for entry in self.summary["steps"] if entry["done"]]
        if self.dry or not (finished or len(ran) == len(self.summary["steps"]) == self.due(host)):
            found["correctness"].append("pending")
            if found["timing"]:
                found["timing"].append("inconclusive")
        judged = verdicts(found["correctness"], found["timing"])
        self.summary.update(status=status, problem=problem, **judged)
        self.write("accept.json", self.summary)
        folder = self.stage
        if self.dry:
            (folder / "NOT_EVIDENCE").write_text("Dry run. Nothing here counts for any limit.\n")
        elif started:
            folder = self.root / "tests" / "results" / self.STEP / self.attempt
            shutil.copytree(self.stage, folder)
        seal(folder)
        if problem:
            print(f"accept: {problem}", file=sys.stderr)
        print(json.dumps({"tool": TOOL, "status": status, "evidence": not self.dry, "results": str(folder), **judged, **scope}), flush=True)
        return status


def verdicts(correct, timed):
    """Correctness and timing, judged apart. A list holds one state for each part that ran."""
    correctness = ("mismatch" if "mismatch" in correct else
                   "match" if correct and set(correct) == {"match"} else "pending")
    timing = ("mismatch" if "mismatch" in timed else "not measured" if not timed else
              "match" if set(timed) == {"match"} else "inconclusive")
    return {"correctness": correctness, "timing": timing}


# S000 is the step before S001 and S002, so their undo goes back to its build. K15 is first due at S007.
PREVIOUS = {"revision": "25854dec2f7e01b4bee134de6f86c46977c4e0d8", "step": "S000"}


def run_server_command(command, cwd, env, timeout, grace=60):
    """subprocess.run for a command that owns a cluster of ci/with_postgres.py: a timeout leaves nothing behind.

    It is asked to end and stop its server first. Then its process group and any postmaster still in its
    folder are killed, and the folder is removed.
    """
    own = tempfile.mkdtemp(prefix="tyns", dir="/tmp")  # short, because a socket path lies below it
    try:
        process = subprocess.Popen(command, cwd=cwd, env={**env, "TYN_PG_TMP": own}, stdout=subprocess.PIPE,
                                   stderr=subprocess.PIPE, text=True, start_new_session=True)
        try:
            output, errors = process.communicate(timeout=timeout)
        except BaseException:
            process.terminate()
            try:
                process.communicate(timeout=grace)
            except subprocess.TimeoutExpired:
                pass
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass
            process.wait()
            raise
        return subprocess.CompletedProcess(command, process.returncode, output, errors)
    finally:
        # A postmaster leads a group of its own, so the kill above does not reach it.
        for record in Path(own).glob("*/data/postmaster.pid"):
            try:
                os.kill(int(record.read_text().split()[0]), signal.SIGKILL)
            except (OSError, ValueError, IndexError):
                pass
        shutil.rmtree(own, ignore_errors=True)


def stock_case(tree, case, folder, pg_bin):
    """One K case by the checker of `tree`, on a server of its own. Keeps what it printed and how it ended."""
    try:
        # This revision's with_postgres.py, which cleans up after a kill; the checker is that of `tree`.
        done = run_server_command([sys.executable, "-B", str(ROOT / "ci/with_postgres.py"), sys.executable, "-B",
                                   "tools/oracle/check.py", case.lower()], tree,  # the checker knows no capitals
                                  {**os.environ, "TYN_PG_BIN": str(pg_bin)}, 600)
    except (OSError, subprocess.SubprocessError):  # the other cases still run and keep what they found
        return "unfinished"
    (folder / f"{case}.json").write_text(json.dumps(
        {"exit_code": done.returncode, "stdout": done.stdout, "stderr": done.stderr}, indent=1) + "\n")
    try:
        status = json.loads(done.stdout.strip().splitlines()[-1])["status"]
        return status if EXIT[status] == done.returncode else "unfinished"
    except (IndexError, KeyError, TypeError, ValueError):
        return "unfinished"


def previous_build(folder, pg_bin, root=ROOT, previous=PREVIOUS, due=("K01", "K02"), not_due={"K15": "S007"}):
    """The due cases of the previous build, from a worktree of it. K01 and K02 of S000 unless told otherwise."""
    with tempfile.TemporaryDirectory(prefix="tyn-previous-") as temporary:
        tree = Path(temporary) / "tree"
        subprocess.run(["git", "worktree", "add", "--detach", tree, previous["revision"]], cwd=root, check=True,
                       capture_output=True, timeout=120)
        try:
            cases = {case: stock_case(tree, case, folder, pg_bin) for case in due}
        finally:
            subprocess.run(["git", "worktree", "remove", "--force", tree], cwd=root, check=True,
                           capture_output=True, timeout=120)
    found = set(cases.values())
    return {**previous, "cases": cases, "not_due": not_due,
            "status": "match" if found == {"match"} else "mismatch" if "mismatch" in found else "unfinished"}


FIRST_COMMIT = {"S004": "1d7d023bcbbaf84495c0cc91be24115928e320ec"}


def earlier_build_refusal(revision, step, root=ROOT):
    """Why `revision` cannot be the build from before `step`, or None when it can."""
    def git(*command):
        return subprocess.run(["git", "-C", str(root), *command], capture_output=True, text=True, timeout=60)

    shallow = git("rev-parse", "--is-shallow-repository")
    if shallow.returncode or shallow.stdout.strip() != "false":
        return "this checkout has no full history, so no earlier build can be rerun: leave the option out"
    if git("merge-base", "--is-ancestor", revision, "HEAD").returncode:
        return f"{revision} is not an ancestor of HEAD"
    # S004 wrote its expected results before S003 was built, so there its first product commit decides.
    begun = (git("merge-base", "--is-ancestor", FIRST_COMMIT[step], revision) if step in FIRST_COMMIT
             else git("cat-file", "-e", f"{revision}:tests/cases/{step}/expected.json"))
    if begun.returncode == 0:
        return f"{revision} already holds {step}: name a commit from before the step"
    # merge-base says 1 for "not an ancestor"; anything else, such as a missing commit, proves nothing.
    if step in FIRST_COMMIT and begun.returncode != 1:
        return f"git cannot tell whether {revision} is from before {step}: exit {begun.returncode}"
    return None


def verify_seed_manifest(path, root=ROOT):
    """A runner reads a seed manifest only after the product has checked its signature."""
    version = tomllib.loads((root / "versions.toml").read_text())["rust"]["version"]
    done = subprocess.run(["rustup", "run", version, "cargo", "run", "--quiet", "--release", "--locked", "--bin",
                           "tynbase", "--", "seed", "verify", "--manifest", str(path)],
                          cwd=root, capture_output=True, text=True, timeout=600)
    if done.returncode:
        raise ValueError(f"the seed manifest is not accepted: {done.stderr.strip()[-200:]}")


def main(arguments, kind=Accept):
    parser = argparse.ArgumentParser(prog="ci/run accept", allow_abbrev=False)
    parser.add_argument("step", choices=[kind.STEP])
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--host", help="H1, H1-S or H1-8 for a smaller measured host, or H1-reduced for correctness only")
    mode.add_argument("--dry-run", action="store_true")
    if kind.LOCAL_STEPS:
        mode.add_argument("--postgres", action="store_true",
                          help="the correctness checks that need only a PostgreSQL server")
    parser.add_argument("--host-facts", type=Path)
    options = parser.parse_args(arguments)
    # A time limit sends SIGTERM. Leave through the publishing of what there is.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(4))
    local = getattr(options, "postgres", False)
    return EXIT[kind(dry=options.dry_run, local=local).accept(options.host, options.host_facts)]


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
