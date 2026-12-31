#!/usr/bin/env python3
"""S006 host adapter for TYN_S006_BACKEND.

Both hosts need the pinned toolchain. On the measured host prepare
seeds/s006-{off,log,key,append,summary}.json with ci/s006_fixture.py as the
seed loader. Calibration builds the exact revision and verifies fixture identity. The SSH account must be the seed owner and support a
user systemd scope. Workload connections use a private forwarded Unix socket.

TYN_S006_ORACLE_DIR names the handoff folder on the measured host, where the
independent verifier runs. After every seal of a leg, this adapter creates the
read-only login and publishes report.json, the workload scripts and request.json
in <dir>/<attempt>/. The verifier answers there with truth.json, transcript.json
and last, by atomic rename, oracle.json. The sealed clone stays up and fenced
until then, or until TYN_S006_ORACLE_WAIT_SECONDS (default 300) ends. No answer
leaves the leg pending. execution/s006-verifier-contract.md gives the formats.
TYN_S006_REFERENCES names the separately measured reference JSON. Evidence
that has not been supplied leaves the affected result pending. Set
TYN_S006_PREVIOUS_SHA / TYN_S006_PREVIOUS_BINARY_SHA256 and
TYN_S006_RELEASE_SHA / TYN_S006_RELEASE_BINARY_SHA256 identify the accepted builds.
"""

import hashlib
import json
import os
import platform
import re
import resource
import select
import shutil
import subprocess
import sys
import tempfile
import time
import traceback
from contextlib import ExitStack, contextmanager
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace

from accept_s002 import clean_head, release_build
from accept_s003 import CellRun, Remote, attempt_path, checked, recorded_dataset, seed_path, seed_receipt
from accept_s006 import FORMAT, LOSERS, MODES, PROFILE_SEED, REPORT_BINDING, artifacts, sha
from s006_driver import (UNSEALED, WORKLOAD_LIMIT_S, VERIFIER_WAIT_LIMIT_S, Pending, verify_capture,
                         verify_report)

DATABASE = "tyn_orders"
VERIFIER = "tyn_verifier"
# Run by the controller on a sealed, fenced clone. The login can read every table and write none.
VERIFIER_SQL = (f"CREATE ROLE {VERIFIER} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS; "
                f"GRANT pg_read_all_data, pg_read_all_settings TO {VERIFIER}; GRANT CONNECT ON DATABASE {DATABASE} TO {VERIFIER}; "
                f"ALTER ROLE {VERIFIER} SET default_transaction_read_only = on;")
EXPORTS = {"orders": "id, status, pad FROM public.orders", "s006_unrelated": "id, status FROM public.s006_unrelated"}
ID = re.compile(r"[0-9a-f]{32}")


def identity(value):
    if not isinstance(value, str) or not ID.fullmatch(value):
        raise ValueError("invalid S006 run or trial ID")
    return value


def private_json(path, value):
    with path.open("x") as output:
        json.dump(value, output, allow_nan=False)
        output.flush()
        os.fsync(output.fileno())


def remote(request):
    target = request["target"]
    alias, root, bin_dir = (target[key] for key in ("measured_alias", "remote_root", "pg_bin"))
    if not re.fullmatch(r"[A-Za-z0-9_.@-]+", alias) or alias.startswith("-"):
        raise ValueError("invalid measured SSH alias")
    if any(not Path(path).is_absolute() for path in (root, bin_dir)):
        raise ValueError("remote paths must be absolute")
    return Remote(SimpleNamespace(measured=alias, remote_root=root)), Path(bin_dir)


def inventory_path(request):
    path = Path(request["artifact_dir"]).resolve(strict=True)
    return (path.parent.parent if "attempt" in request else path.parent) / "s006-inventory.jsonl"


def reserve(request, attempt):
    with inventory_path(request).open("a") as output:
        output.write(json.dumps({"run": request["run_id"], "leg": request.get("attempt"), "attempt": attempt}) + "\n")
        output.flush()
        os.fsync(output.fileno())


def attempt_after(leg, index):
    return hashlib.sha256(f"{leg}/{index}".encode()).hexdigest()[:32]


class DeadlineExpired(TimeoutError):
    """A measured operation reached its own deadline."""


class Measurement(CellRun):
    def __init__(self, host, pg_bin, mode, attempt, log, binary):
        self.identity = identity(attempt)
        self.host = host
        self.log = log
        self.mode = mode
        name = f"tyn-s006-{self.identity}.scope"
        super().__init__(host.command(
            "systemd-run", "--user", "--scope", "--quiet", f"--unit={name}",
            "env", f"TYN_PG_BIN={pg_bin}", f"PGDATABASE={DATABASE}",
            binary, "cell", "session", "--seed", f"s006-{mode}",
            "--mode", mode, "--attempt", self.identity,
        ))

    def __exit__(self, error_type, *_):
        super().__exit__()
        self.log.write_bytes(self.errors)
        if hasattr(self, "socket"):
            raw = self.log.with_suffix(".worker.log")
            command = self.host.command("cat", "--", self.socket.parent / "postgresql.worker.log")
            try:
                with raw.open("xb") as output:
                    subprocess.run(command, stdout=output, stderr=subprocess.DEVNULL, check=True, timeout=45)
            except (OSError, subprocess.SubprocessError):
                if error_type is None:
                    raise

    def verify_ready(self):
        event, _ = self.ready()
        socket = Path("/tmp") / f"tyn-cell-{self.identity}" / "socket"
        if (event["attempt"] != self.identity or event["dataset"] != f"tyn/workers/{self.identity}"
                or event["mode"] != self.mode or Path(event["socket"]) != socket
                or event["format"] != "tyn-s006-provision/1" or not isinstance(event["identity"], dict)
                or not isinstance(event["clock"], str)
                or not re.fullmatch(r"[0-9a-f]{64}", event["seed_manifest_digest"])):
            raise ValueError("cell returned another trial's resources")
        self.socket, self.port, self.clock = socket, event["port"], event["clock"]
        self.provision = event
        return event["dataset"]

    def command_response(self, name, expected, timeout=240):
        self.watch.write(f"{name}\n".encode())
        self.watch.flush()
        until = time.monotonic() + timeout
        while b"\n" not in self.pending:
            remaining = until - time.monotonic()
            if remaining <= 0 or not select.select([self.process.stdout], [], [], remaining)[0]:
                if name == "seal":
                    raise DeadlineExpired("measurement seal deadline expired")
                raise TimeoutError("measurement cell response is missing")
            block = os.read(self.process.stdout.fileno(), 4096)
            if not block:
                raise RuntimeError("measurement cell exited early")
            self.pending += block
            if len(self.pending) > 8192:
                raise ValueError("oversized cell response")
        line, _, self.pending = self.pending.partition(b"\n")
        event = json.loads(line)
        if event["event"] != expected:
            raise ValueError("unexpected measurement cell response")
        return event

    def clean(self):
        self.command_response("stop", "clean", timeout=30)
        if self.process.wait(timeout=10):
            raise RuntimeError("measured cell shutdown was not confirmed")


@contextmanager
def tunnel(cell, local):
    socket = local / f".s.PGSQL.{cell.port}"
    destination = cell.socket / socket.name
    # A remote command, not -N: OpenSSH's server turns Nagle off (TCP_NODELAY) only when a session starts one
    # (session.c do_exec_no_pty). Without it, replies wait up to 40 ms for the client's delayed ACK. `cat` ends
    # with the connection.
    command = ["ssh", "-T", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10",
               "-o", "ExitOnForwardFailure=yes", "-o", "StreamLocalBindUnlink=no",
               "-L", f"{socket}:{destination}", "--", cell.host.settings.measured, "cat"]
    process = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL,
                               stderr=subprocess.DEVNULL)
    try:
        until = time.monotonic() + 10
        while not socket.is_socket():
            if process.poll() is not None or time.monotonic() >= until:
                raise RuntimeError("private load socket was not established")
            time.sleep(0.02)
        yield
    finally:
        process.stdin.close()
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


def pgbench_samples(paths, first_ns, last_ns, throttled):
    values, unavailable = [], 0
    for path in paths:
        for line in path.read_text().splitlines():
            fields = line.split()
            if len(fields) != (7 if throttled else 6):
                raise ValueError("incomplete pgbench transaction log")
            at = int(fields[4]) * 1_000_000_000 + int(fields[5]) * 1000
            if fields[2] == "failed":
                raise ValueError("pgbench transaction failed")
            if fields[2] == "skipped":
                # These rows carry no end-to-end latency for recovering the planned arrival.
                unavailable += 1
                continue
            latency_ns = int(fields[2]) * 1000
            if latency_ns < 0 or (throttled and not 0 <= int(fields[6]) * 1000 <= latency_ns):
                raise ValueError("invalid pgbench latency and scheduling lag")
            if first_ns <= at - latency_ns < last_ns:
                values.append(max(1, latency_ns))
    if not values and not unavailable:
        raise ValueError("no measured pgbench transactions")
    return values, unavailable


def word_time(seconds):
    return int(seconds * 1_000_000_000)


def pgbench_command(pg_bin, socket, port, script, directory, clients, rate, stop, seed):
    command = [pg_bin / "pgbench", "-n", "-h", socket, "-p", str(port), "-U", "tyn_agent", "-f", script,
               "-c", str(clients), "-j", str(clients), "--max-tries=1", "--exit-on-abort", "--random-seed", str(seed),
               "-l", f"--log-prefix={directory / 'transactions'}", *stop]
    if rate is not None:
        command.extend((f"--rate={rate}", "--latency-limit=1000"))
    return [*command, DATABASE]


def wait_until(process, at):
    while (remaining := at - time.monotonic()) > 0:
        if process.poll() is not None:
            raise ValueError("load exited before its scheduled measurement boundary")
        time.sleep(min(remaining, 0.1))


def load_bin(request):
    folder = Path(os.environ.get("TYN_S006_LOAD_PG_BIN", request["target"]["pg_bin"]))
    if not folder.is_absolute():
        raise ValueError("local PostgreSQL bin path must be absolute")
    return folder


def verify_load_version(request):
    binary = load_bin(request) / "pgbench"
    expected = request["measured_versions"]["postgresql"]
    if checked(binary, "--version", timeout=10).strip().split()[:3] != ["pgbench", "(PostgreSQL)", expected]:
        raise ValueError("load-host pgbench does not match the pinned PostgreSQL server")


def run_pgbench(command, directory, cell, duration=None, warmup=0, checkpoint_at=None):
    before = None if warmup else cell.command_response("stats", "stats")
    with (directory / "pgbench.log").open("xb") as log:
        process = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT,
                                   env={"PATH": os.environ.get("PATH", os.defpath), "LC_ALL": "C"})
        try:
            start, wall = time.monotonic(), time.time_ns()
            if warmup:
                wait_until(process, start + warmup)
                before = cell.command_response("stats", "stats")
            if checkpoint_at is not None:
                wait_until(process, start + warmup + duration * checkpoint_at)
                cell.command_response("checkpoint", "checkpoint")
            limit = duration + warmup + 20 if duration is not None else WORKLOAD_LIMIT_S
            try:
                status = process.wait(timeout=max(1, limit - (time.monotonic() - start)))
            except subprocess.TimeoutExpired as error:
                raise DeadlineExpired("pgbench exceeded its workload deadline") from error
            if status:
                raise RuntimeError("pgbench did not finish")
            after = cell.command_response("stats", "stats")
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
    end = wall + word_time(warmup + duration) if duration is not None else time.time_ns() + 1
    samples, skipped = pgbench_samples(sorted(directory.glob("transactions.*")), wall + word_time(warmup),
                                       end, any(str(item).startswith("--rate=") for item in command))
    if after["cpu_ns"] <= before["cpu_ns"] or after["wal_bytes"] < before["wal_bytes"]:
        raise ValueError("measured counters reset or are unavailable")
    return {"latency_ns": samples, "skipped": skipped, "cpu_ns": after["cpu_ns"] - before["cpu_ns"],
            "wal_bytes": after["wal_bytes"] - before["wal_bytes"], "cpu_end_ns": after["cpu_ns"]}


def controller_sql(socket, port, pg_bin, sql, timeout=15):
    result = subprocess.run(
        [pg_bin / "psql", "-XqAtw", "-v", "ON_ERROR_STOP=1", "-U", "tyn_control",
         "-h", socket, "-p", str(port), "-d", DATABASE, "-f", "-"],
        input=sql, capture_output=True, text=True, timeout=timeout,
        env={"PATH": os.environ.get("PATH", os.defpath), "LC_ALL": "C"},
    )
    if result.returncode or result.stderr:
        raise ValueError("private ledger controller query did not finish")
    return result.stdout.strip()


def host_binding(pool):
    boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
    if not re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", boot):
        raise ValueError("invalid measured boot identity")
    guid = int(checked("sudo", "-n", "zpool", "get", "-Hp", "-o", "value", "load_guid", pool).strip())
    if not 0 < guid < 2**64:
        raise ValueError("invalid measured pool identity")
    return boot, guid


def fence(sql):
    sql("ALTER ROLE tyn_agent NOLOGIN")
    if sql("SELECT NOT EXISTS (SELECT FROM pg_stat_activity WHERE backend_type = 'client backend' "
           "AND pid <> pg_backend_pid()) AND NOT EXISTS (SELECT FROM pg_prepared_xacts)") != "t":
        raise ValueError("writers or prepared transactions remain at seal")


def measured_cell(attempt, port, mode):
    path = attempt_path(identity(attempt))
    dataset = recorded_dataset(path, attempt)
    marker = path / "measurement.json"
    if marker.is_symlink():
        raise ValueError("invalid measurement scope marker")
    scope = json.loads(marker.read_text())
    if any(scope[key] != expected for key, expected in
           (("attempt", attempt), ("dataset", dataset), ("port", port), ("mode", mode))):
        raise ValueError("ledger endpoint is not the recorded measured cell")
    return path, dataset


def reader_limit(report, mode):
    return json.loads(report.read_text()) == {
        "format": "tyn-rival-facts/1", "mode": mode, "capture_status": "incomplete",
        "verdict": None, "reason": "ledger result exceeded the read limit",
    }


def ledger_command(request):
    start = time.monotonic_ns()
    cpu_start = helper_cpu_ns()
    attempt = identity(request["attempt"])
    port = request["port"]
    pg_bin = Path(request["pg_bin"])
    action, mode = request["action"], request["mode"]
    if not 49152 <= port <= 65535 or mode not in ("key", "append", "summary") or not pg_bin.is_absolute():
        raise ValueError("invalid ledger endpoint")
    work, dataset = measured_cell(attempt, port, mode)

    def sql(text):
        return controller_sql(work / "socket", port, pg_bin, text)

    if action == "fence":
        fence(sql)
        return {"status": "fenced"}
    # "hold" and "read" are a seal cut in two, for the case that is killed between the commit and the result.
    if action not in ("open", "seal", "hold", "read"):
        raise ValueError("unknown ledger operation")
    bound = work / "ledger-boundary.json"
    nonce_path = work / "ledger-nonce"
    boot, guid = host_binding(dataset.split("/", 1)[0])
    if sql("SELECT mode FROM tyn_capture.installation") != mode:
        raise ValueError("ledger mode differs from the seed")
    epoch = sql("SELECT extract(epoch FROM pg_postmaster_start_time())::numeric")
    if not re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", epoch):
        raise ValueError("invalid server epoch")
    binding = {"boot": boot, "pool_load_guid": guid, "server_start": epoch}
    if action == "open":
        with nonce_path.open("xb") as output:
            output.write(os.urandom(32))
        private_json(bound, binding)
    else:
        if json.loads(bound.read_text()) != binding:
            raise ValueError("ledger server or measured host changed after OPEN")
    nonce = nonce_path.read_bytes()
    if len(nonce) != 32:
        raise ValueError("invalid private ledger boundary")
    if action != "read":
        kind = "OPEN" if action == "open" else "SEAL"
        if kind == "SEAL":
            fence(sql)
        sql(
            "BEGIN; SET LOCAL synchronous_commit = on; SET LOCAL log_min_error_statement = panic; "
            "INSERT INTO tyn_capture.markers"
            "(kind, attempt_id, generation, nonce, boot_id, pool_load_guid, server_start) "
            f"VALUES ('{kind}', '{attempt}'::uuid, 0, decode('{nonce.hex()}', 'hex'), "
            f"'{boot}'::uuid, {guid}, pg_postmaster_start_time()); COMMIT;"
        )
    if action in ("open", "hold"):
        return {"status": "open" if action == "open" else "held"}

    services = "[sealed]\n" + f"host={work / 'socket'}\nport={port}\nuser=tyn_control\ndbname={DATABASE}\n"
    if mode == "key":
        scratch_port = request["scratch_port"]
        if not 49152 <= scratch_port <= 65535:
            raise ValueError("invalid scratch endpoint")
        scratch, _ = measured_cell(request["scratch"], scratch_port, mode)
        services += "[seed]\n" + f"host={scratch / 'socket'}\nport={scratch_port}\nuser=tyn_control\ndbname={DATABASE}\n"
    service = work / "s006-services.conf"
    with service.open("x") as output:
        output.write(services)
    reader = {"key": "r2_trigger_ledger", "append": "r2_append_ledger", "summary": "r2_summary_ledger"}[mode]
    try:
        output = subprocess.run(
            [sys.executable, "-B", f"bench/rivals/{reader}/read.py", "--sealed-service", "sealed",
             *(["--seed-service", "seed"] if mode == "key" else []),
             "--catalog", work / "postgresql.capture-catalog.json", "--attempt", attempt, "--generation", "0",
             "--nonce-file", nonce_path, "--boot-id", boot, "--pool-load-guid", str(guid),
             "--output", work / "report.json"],
            text=True, capture_output=True, timeout=request.get("seal_seconds", 240),
            env={"PATH": f"{pg_bin}{os.pathsep}{os.environ.get('PATH', os.defpath)}",
                 "LC_ALL": "C", "PGSERVICEFILE": str(service)},
        )
    except subprocess.TimeoutExpired:
        if "seal_seconds" not in request:
            raise
        if host_binding(dataset.split("/", 1)[0]) != (boot, guid):
            raise ValueError("measured host clock or pool changed at seal")
        return {"status": "over_time", "clock": boot}
    if output.returncode:
        if output.returncode == 3 and (work / "report.json").is_file():
            bind_report(work, attempt, mode)
            if action == "seal" and "seal_seconds" in request and reader_limit(work / "report.json", mode):
                if host_binding(dataset.split("/", 1)[0]) != (boot, guid):
                    raise ValueError("measured host clock or pool changed at seal")
                return {"status": "read_limit", "clock": boot}
            if action == "read":
                return {"status": "incomplete", "reason": "the reader published an incomplete report"}
        if action == "read":
            return {"status": "unread", "reason": f"the reader exited {output.returncode} without a report"}
        raise ValueError(f"trigger reader did not publish complete evidence (exit {output.returncode})")
    observed = json.loads(output.stdout)
    if not start < observed["report_fsynced_monotonic_ns"] or host_binding(dataset.split("/", 1)[0]) != (boot, guid):
        raise ValueError("measured host clock or pool changed at seal")
    bind_report(work, attempt, mode)
    return {"status": "sealed", "seal_ns": start, "fsynced_ns": observed["report_fsynced_monotonic_ns"],
            "clock": boot, "helper_cpu_ns": helper_cpu_ns() - cpu_start}


def helper_cpu_ns():
    children = resource.getrusage(resource.RUSAGE_CHILDREN)
    return time.process_time_ns() + word_time(children.ru_utime + children.ru_stime)


def host_call(host, operation, request, timeout=None, program="ci/s006_backend.py"):
    command = host.command("target/pins/python/bin/python3", "-B", program, operation)
    result = subprocess.run(command, input=json.dumps(request), capture_output=True, text=True, timeout=timeout or (660 if operation in ("_prepare", "_export") else 265))
    if result.returncode:
        detail = re.search(r"trigger reader did not publish complete evidence \(exit -?\d+\)", result.stderr or "")
        reason = f": {detail[0]}" if detail else ""
        raise ValueError(f"measured {operation} did not finish (exit {result.returncode}){reason}")
    return json.loads(result.stdout)


def ledger(cell, pg_bin, mode, action, **extra):
    return host_call(cell.host, "_ledger", {"attempt": cell.identity, "port": cell.port,
                     "pg_bin": str(pg_bin), "mode": mode, "action": action, **extra},
                     timeout=extra["seal_seconds"] + 60 if "seal_seconds" in extra else None)


def measured_clock():
    return {"clock": Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
            "seal_ns": time.monotonic_ns()}


def bind_report(work, attempt, mode):
    """Record which measured attempt published these report bytes."""
    publish_once(work / "report-binding.json", json.dumps(
        {"format": REPORT_BINDING, "attempt": attempt, "mode": mode,
         "report_sha256": sha(work / "report.json")}).encode())


def publish_log(request):
    stamp = measured_clock()
    cpu_start = helper_cpu_ns()
    work, _ = measured_cell(request["attempt"], request["port"], "log")
    capture = work / "capture.json"
    if request.get("may_be_missing") and not capture.exists():
        return {"status": "unread", "reason": "the session that held the log evidence was killed before its read, "
                                              "and nothing else can read it"}
    if capture.is_symlink() or not capture.is_file():
        raise ValueError("owned capture file is missing")
    with (work / "report.json").open("xb") as output:
        output.write(capture.read_bytes())
        output.flush()
        os.fsync(output.fileno())
    fd = os.open(work, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
        fsynced = time.monotonic_ns()
        bind_report(work, request["attempt"], "log")
        return {**stamp, "fsynced_ns": fsynced, "helper_cpu_ns": helper_cpu_ns() - cpu_start}
    finally:
        os.close(fd)


def publish_once(target, data):
    """Publish complete bytes durably and never replace an earlier file."""
    with tempfile.NamedTemporaryFile(dir=target.parent, delete=False) as output:
        temporary = Path(output.name)
        try:
            output.write(data)
            output.flush()
            os.fsync(output.fileno())
            os.link(temporary, target)
        finally:
            temporary.unlink()
    descriptor = os.open(target.parent, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def verify_on_host(request):
    """On the measured host: hand one sealed trial to the verifier and wait, bounded, for its answer."""
    wait = request["wait"]
    if not 0 <= wait <= VERIFIER_WAIT_LIMIT_S:
        raise ValueError("the verification wait must be between 0 and 900 seconds")
    binding, port = request["binding"], request["port"]
    attempt = identity(binding["attempt"])
    work, _ = measured_cell(attempt, port, binding["mode"])
    report = work / "report.json"
    if sha(report) != binding["report_sha256"]:
        raise ValueError("the published report changed before verification")
    live = json.loads((work / "measurement.json").read_text()).get("identity")
    if not live:
        return {"status": "pending", "reason": "the cell reports no live identity"}
    source = Path(request["handoff_dir"]).resolve(strict=True) / attempt
    source.mkdir(mode=0o700, exist_ok=True)
    if source.resolve() != source:
        raise ValueError("the verification folder is a symbolic link")
    controller_sql(work / "socket", port, Path(request["pg_bin"]), VERIFIER_SQL)
    publish_once(source / "report.json", report.read_bytes())
    scripts = []
    for name, text in request["scripts"].items():
        publish_once(source / name, text.encode())
        scripts.append({"path": str(source / name), "sha256": sha(source / name)})
    publish_once(source / "request.json", json.dumps({
        **binding, **request["trial"], "scripts": scripts,
        "connection": {"socket_dir": str(work / "socket"), "port": port, "database": DATABASE,
                       "user": VERIFIER, "live_identity": live}}, allow_nan=False).encode())
    oracle = source / "oracle.json"
    until = time.monotonic() + wait
    while not oracle.is_file():
        if time.monotonic() >= until:
            return {"status": "pending", "reason": "independent per-report verification is missing"}
        time.sleep(0.5)
    if oracle.resolve() != oracle:
        return {"status": "pending", "reason": "the verification receipt is a symbolic link"}
    return {"status": "answered", "folder": str(source)}


def read_report(cell, directory, context, seconds=90, *, refused=False):
    """Copy the durable report and its publication binding to the load host."""
    path = directory / "report.json"
    command = cell.host.command("cat", "--", cell.socket.parent / "report.json")
    with path.open("xb") as report:
        subprocess.run(command, check=True, stdout=report, stderr=subprocess.DEVNULL, timeout=seconds)
        report.flush()
        os.fsync(report.fileno())
    stamp = {"run_id": context["run_id"], "attempt": cell.identity, "report_sha256": sha(path)}
    command = cell.host.command("cat", "--", cell.socket.parent / "report-binding.json")
    published = subprocess.run(command, check=True, capture_output=True, timeout=90).stdout
    if json.loads(published) != {"format": REPORT_BINDING, "attempt": cell.identity, "mode": context["mode"],
                                 "report_sha256": stamp["report_sha256"]}:
        raise ValueError("the copied report is not the one this attempt published")
    publish_once(directory / "report-binding.json", published)
    if refused:
        if not reader_limit(path, context["mode"]):
            raise ValueError("the copied report does not confirm the reader limit")
    else:
        verify_capture(path, cell.identity, context["mode"])
    return stamp


def verify_report_on_host(cell, pg_bin, directory, context, stamp, clone_start):
    """Ask the independent verifier while the sealed clone is still up, outside all timers."""
    handoff = os.environ.get("TYN_S006_ORACLE_DIR")
    if not handoff or not Path(handoff).is_absolute():
        raise Pending("independent per-report verification is missing")
    wait = float(os.environ.get("TYN_S006_ORACLE_WAIT_SECONDS", "300"))
    mode = context["mode"]
    seed = context["build"]["seeds"][mode]
    scripts = {"work.sql": (directory / "work.sql").read_text()}
    if (side := directory / "unrelated" / "work.sql").is_file():
        scripts["unrelated-work.sql"] = side.read_text()
    request = {
        "port": cell.port, "pg_bin": str(pg_bin), "handoff_dir": handoff, "wait": wait, "scripts": scripts,
        "binding": {**stamp, "mode": mode, **{key: context[key] for key in ("sha", "host_facts_sha256")}},
        "trial": {"case": None, "profile": verifier_profile(context["stage"]), "pair": context.get("pair"),
                  "fixture_seed": context.get("fixture_seed", 20260926),
                  "load_seed": load_seed(context, int(directory.name)),
                  "rows": {table: export["rows"] for table, export in context["before_export"].items()},
                  "policy": workload_policy(context), "clone_start": clone_start,
                  "seed": {key: seed[key] for key in ("seed_id", "manifest_digest")},
                  "before_export": context["before_export"]},
    }
    answer = host_call(cell.host, "_verify", request, timeout=wait + 120)
    if answer["status"] != "answered":
        raise NoAnswer(answer["reason"])
    source = Path(answer["folder"])
    for name in ("oracle.json", "truth.json", "transcript.json"):
        with (directory / name).open("xb") as output:
            subprocess.run(cell.host.command("cat", "--", source / name), check=True, stdout=output,
                           stderr=subprocess.DEVNULL, timeout=600)
            output.flush()
            os.fsync(output.fileno())
    result = {**stamp, "oracle_sha256": sha(directory / "oracle.json")}
    return result if verify_report(result, directory, context) == "match" else None


def copy_raw(path, target):
    target.parent.mkdir(parents=True, exist_ok=True)
    with path.open("rb") as source, target.open("xb") as output:
        shutil.copyfileobj(source, output)
        output.flush()
        os.fsync(output.fileno())


def counted_update(table, assignment, predicate, count):
    return (f"WITH changed AS (UPDATE public.{table} SET {assignment} WHERE {predicate} RETURNING 1)\n"
            f"SELECT 1 / (count(*) = {count})::integer FROM changed;\n")


def verifier_profile(stage):
    """P1-seal and P1-long are the P1 workload with another length: the verifier knows them as P1."""
    return "P1" if stage in ("P1-seal", "P1-long") else stage


def load_seed(request, index):
    return request.get("fixture_seed", 20260926) + 32 * request.get("pair", 0) + index


def workload_policy(request):
    """The keys and end state the public workload script declares. An input, never an observed result."""
    stage = request["stage"]
    step = "status becomes (coalesce(status, 0) + 1) % 4 once for each committed update of the row"

    def rows(last):
        # The scripts skip id 10, which the fixture does not hold.
        return [[1, last]] if last < 10 else [[1, 9], [11, last]]

    if stage in ("P1", "P1-seal", "P1-long", "calibration"):
        orders = {"allowed_ids": rows(101), "goal": step}
    elif stage == "wide_rows":
        orders = {"allowed_ids": rows(1000001), "goal": "pad becomes 2048 letters x; status is unchanged",
                  "committed_updates": 1}
    elif stage == "hot_key":
        orders = {"allowed_ids": rows(1), "goal": step, "committed_updates": 100_000}
    else:
        count = request.get("touched_keys", 10_000)
        orders = {"allowed_ids": rows(count + 1 if count >= 10 else count), "goal": step, "committed_updates": count}
    policy = {"public.orders": orders}
    if stage == "unrelated_writes":
        policy["public.s006_unrelated"] = {"allowed_ids": [[1, 100]], "goal": step}
    return policy


def start_state(request):
    """Read the clone's next transaction ID and write counters before its first workload write."""
    work, _ = measured_cell(request["attempt"], request["port"], request["mode"])
    query = ("SELECT json_build_object('next_xid', pg_snapshot_xmax(pg_current_snapshot())::text, 'tables', "
             "(SELECT json_object_agg(format('%s.%s', schemaname, relname), json_build_object("
             "'n_tup_ins', n_tup_ins, 'n_tup_upd', n_tup_upd, 'n_tup_del', n_tup_del)) FROM pg_stat_user_tables))")
    return json.loads(controller_sql(work / "socket", request["port"], Path(request["pg_bin"]), query))


def load(cellspec, request, index, directory, local, parallel):
    stage = request["stage"]
    script = directory / "work.sql"
    rate = None if stage in ("calibration", "P1D-1", "P1D-8", "hot_key") else request["offered_rate"] / parallel
    pg_bin = load_bin(request)
    seed = load_seed(request, index)
    update_order = counted_update("orders", "status = (coalesce(status, 0) + 1) % 4", "id = :key + (:key >= 10)::integer", 1)
    if stage == "P1-seal":  # the P1 load with a fixed count, so that the log evidence stays under its limit
        script.write_text("\\set key random(1, 100)\n" + update_order)
        command = pgbench_command(pg_bin, local, cellspec.port, script, directory, request["clients_per_trial"], rate,
                                  ["-t", str(request["transactions_per_client"])], seed)
        return run_pgbench(command, directory, cellspec)
    if stage in ("P1", "P1-long", "calibration"):
        script.write_text("\\set key random(1, 100)\n" + update_order)
        duration = request.get("duration_seconds", 60)
        warmup = request.get("warmup_seconds", 15)
        clients = request.get("clients_per_trial", 32)
        command = pgbench_command(pg_bin, local, cellspec.port, script, directory, clients, rate,
                                  ["-T", str(duration + warmup)], seed)
        return run_pgbench(command, directory, cellspec, duration, warmup, request.get("checkpoint_at_share"))
    if stage == "wide_rows":
        script.write_text(counted_update("orders", "pad = repeat('x', 2048)", "id BETWEEN 1 AND 1000001", 1000000))
        transactions = 1
    elif stage == "hot_key":
        script.write_text(counted_update("orders", "status = (coalesce(status, 0) + 1) % 4", "id = 1", 1))
        transactions = 100_000
    else:
        script.write_text("\\set key :key + 1\n" + update_order)
        transactions = request.get("touched_keys", 10_000)
    command = pgbench_command(pg_bin, local, cellspec.port, script, directory, 1, rate,
                              ["-t", str(transactions), "-D", "key=0"], seed)
    if stage != "unrelated_writes":
        return run_pgbench(command, directory, cellspec)
    unrelated_rate = os.environ.get("TYN_S006_UNRELATED_RATE")
    if not unrelated_rate or not 0 < float(unrelated_rate) < float("inf"):
        raise Pending("unrelated-write workload needs its fixed offered rate")
    side = directory / "unrelated"
    side.mkdir()
    side_script = side / "work.sql"
    side_script.write_text("\\set key random(1, 100)\n"
                           + counted_update("s006_unrelated", "status = (coalesce(status, 0) + 1) % 4", "id = :key", 1))
    side_command = pgbench_command(pg_bin, local, cellspec.port, side_script, side, 1, float(unrelated_rate),
                                   ["-T", str(WORKLOAD_LIMIT_S)], seed + 1)
    with (side / "pgbench.log").open("xb") as log:
        side_process = subprocess.Popen(side_command, stdout=log, stderr=subprocess.STDOUT)
        try:
            result = run_pgbench(command, directory, cellspec)
            if side_process.poll() is not None:
                raise ValueError("the unrelated workload ended before the measured trial")
            return result
        except DeadlineExpired:
            # The side workload can finish normally at the same deadline.
            if side_process.poll() not in (None, 0):
                raise ValueError("the unrelated workload failed during the measured trial")
            raise
        finally:
            if side_process.poll() is None:
                side_process.terminate()
                try:
                    side_process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    side_process.kill()
                    side_process.wait()


def start_cell(stack, context, host, pg_bin, mode, attempt, directory, label):
    reserve(context, attempt)
    cell = stack.enter_context(Measurement(host, pg_bin, mode, attempt, directory / f"{label}.stderr",
                                             context["build"]["binary"]))
    dataset = cell.verify_ready()
    if cell.provision["seed_manifest_digest"] != context["build"]["seeds"][mode]["manifest_digest"]:
        raise ValueError("cell seed differs from the verified seed")
    private_json(directory / f"{label}.json", cell.provision)
    return cell, dataset


class NoAnswer(Pending):
    """The verifier's answer did not come in its time."""


class Lost(RuntimeError):
    """A losing case: the method did not seal it. A result of that method; the run goes on."""


class Unchecked(RuntimeError):
    """A losing case: sealed, but this runner did not get the report checked."""


def seal_log(cell, losing):
    """SEAL the log cell. In a losing case the product's own refusal of too much evidence is the log's result."""
    try:
        cell.command_response("seal", "sealed", timeout=WORKLOAD_LIMIT_S if losing else 240)
    except DeadlineExpired:
        if losing:
            raise Lost(f"its seal was not finished within {WORKLOAD_LIMIT_S} s") from None
        raise
    except RuntimeError:
        if losing:
            _, cell.errors = cell.process.communicate(timeout=60)
            cell.drained = True
            if any(line.endswith(b"evidence read incomplete: over the reader's limit")
                   for line in cell.errors.splitlines()):
                raise Lost("over the reader's limit: the log cannot verify an attempt above 64 MiB "
                           "or 1,000,000 frames") from None
        raise


def clean_after_loss(cells):
    """Stop the cells as a normal leg does. A cell that exited, or is still busy, cannot answer: it destroys its
    clone when its session closes, and the cleanup step confirms that."""
    for cell in reversed(cells):
        if not getattr(cell, "drained", False):
            try:
                cell.clean()
            except (OSError, RuntimeError, ValueError, subprocess.SubprocessError):
                pass


def run_trial(context, directory):
    mode, count = context["mode"], context["trials"]
    leg = identity(context["attempt"])
    if mode not in MODES or type(count) is not int or count not in (1, 8):
        raise ValueError("unknown production trial shape")
    host, pg_bin = remote(context)
    cells, clones, sessions, starts = [], [], [], []
    with ExitStack() as stack:
        for index in range(count):
            output = directory / str(index)
            output.mkdir(mode=0o700)
            attempt = attempt_after(leg, index)
            cell, dataset = start_cell(stack, context, host, pg_bin, mode, attempt, output, "cell")
            scratch = None
            scratch_start = None
            if mode == "key":
                scratch, _ = start_cell(stack, context, host, pg_bin, mode, attempt_after(leg, f"seed-{index}"),
                                        output, "scratch")
                cells.append(scratch)
                scratch_start = scratch.command_response("stats", "stats")["cpu_ns"]
                ledger(scratch, pg_bin, mode, "fence")
            if mode in ("key", "append", "summary"):
                ledger(cell, pg_bin, mode, "open")
            starts.append(host_call(host, "_start_state", {"attempt": cell.identity, "port": cell.port,
                                                          "mode": mode, "pg_bin": str(pg_bin)}))
            local = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="s006-", dir="/tmp")))
            stack.enter_context(tunnel(cell, local))
            cells.append(cell)
            clones.append(dataset)
            sessions.append((cell, scratch, output, local, scratch_start))

        try:
            with ThreadPoolExecutor(max_workers=count) as pool:
                loads = list(pool.map(
                    lambda index: load(sessions[index][0], context, index, sessions[index][2], sessions[index][3],
                                       count),
                    range(count),
                ))
        except DeadlineExpired:
            if context["stage"] not in LOSERS:
                raise
            # A losing case over its limit is a result of that method: the stage goes on.
            return {"prepared": {"clock": sessions[0][0].clock, "clones": clones},
                    "load": {"outcome": "censored", "deadline_ns": word_time(WORKLOAD_LIMIT_S)}}
        for (_, _, output, _, _), sample in zip(sessions, loads, strict=True):
            private_json(output / "load.json", {key: value for key, value in sample.items() if key != "latency_ns"})

        latencies = [value for sample in loads for value in sample["latency_ns"]]
        skipped = sum(sample["skipped"] for sample in loads)
        if skipped:
            return {"prepared": {"clock": sessions[0][0].clock, "clones": clones},
                    "load": {"outcome": "censored", "deadline_ns": word_time(1)}}
        observed = {"outcome": "verified", "latency_ns": latencies, "committed_rows": len(latencies),
                    "offered_rate": context.get("offered_rate"),
                    **{key: sum(sample[key] for sample in loads) for key in ("cpu_ns", "wal_bytes")}}
        if context["stage"] not in ("calibration", "P1", "P1-long"):
            required = (1 if context["stage"] == "wide_rows" else 100_000 if context["stage"] == "hot_key"
                        else context["clients_per_trial"] * context["transactions_per_client"]
                        if context["stage"] == "P1-seal" else context.get("touched_keys", 10_000))
            if any(len(sample["latency_ns"]) != required for sample in loads):
                raise ValueError("unexpected transaction count in the pgbench logs")

        losing = context["stage"] in LOSERS

        def seal(index):
            cell, scratch, output, _, scratch_start = sessions[index]
            if mode == "log":
                seal_log(cell, losing)
                stamped = host_call(host, "_publish_log", {"attempt": cell.identity, "port": cell.port})
            else:
                extra = {} if scratch is None else {"scratch": scratch.identity, "scratch_port": scratch.port}
                if losing:
                    extra["seal_seconds"] = WORKLOAD_LIMIT_S
                stamped = ledger(cell, pg_bin, mode, "seal", **extra)
                if losing and stamped.get("status") in ("read_limit", "over_time"):
                    if stamped["clock"] != cell.clock or stamped["clock"] != batch["clock"]:
                        raise ValueError("reader result spans different measured clocks")
                    if stamped["status"] == "over_time":
                        raise Lost(f"its seal was not finished within {WORKLOAD_LIMIT_S} s")
                    read_report(cell, output, context, refused=True)
                    raise Lost("ledger result exceeded the read limit")
            if (stamped["clock"] != cell.clock or stamped["clock"] != batch["clock"]
                    or not batch["seal_ns"] <= stamped["seal_ns"] < stamped["fsynced_ns"]):
                raise ValueError("incomplete or inconsistent measured seal timing")
            private_json(output / "seal-clock.json", stamped)
            final = cell.command_response("stats", "stats")["cpu_ns"]
            if final < loads[index]["cpu_end_ns"]:
                raise ValueError("the trial CPU counter reset during seal")
            scratch_cpu = 0
            if scratch is not None:
                scratch_cpu = scratch.command_response("stats", "stats")["cpu_ns"] - scratch_start
            helper_cpu = stamped["helper_cpu_ns"]
            if min(scratch_cpu, helper_cpu) < 0:
                raise ValueError("seal CPU counter reset")
            cpu = {"cell_ns": loads[index]["cpu_ns"] + final - loads[index]["cpu_end_ns"],
                   "scratch_ns": scratch_cpu, "helper_ns": helper_cpu}
            private_json(output / "seal-cpu.json", cpu)
            try:
                copied = read_report(cell, output, context, 600 if losing else 90)
            except subprocess.TimeoutExpired:
                if not losing:
                    raise
                # The copy is this runner's tooling, not the method: the leg is neither lost nor verified.
                raise Unchecked("sealed, report not checked: the copy of the report was not done in 600 s",
                                {"seal_request_ns": batch["seal_ns"], "fsynced_ns": stamped["fsynced_ns"]})
            return stamped["fsynced_ns"], sum(cpu.values()), copied

        result = {"prepared": {"clones": clones, "clock": sessions[0][0].clock}, "load": observed}
        if mode != "off" and context["stage"] not in UNSEALED:
            batch = host_call(host, "_clock", {})
            private_json(directory / "seal-batch.json", batch)
            try:
                with ThreadPoolExecutor(max_workers=count) as pool:
                    sealed = list(pool.map(seal, range(count)))
            except Lost as error:
                clean_after_loss(cells)
                return {**result, "seal": {"outcome": "lost", "reason": str(error)}}
            except Unchecked as error:
                clean_after_loss(cells)
                return {**result, "seal": {"outcome": "unchecked", "reason": error.args[0], **error.args[1]}}
            with ThreadPoolExecutor(max_workers=count) as pool:
                # Only after every seal, so no verifier runs while another trial is still timed.
                def verify(index):
                    started = time.monotonic()
                    report = verify_report_on_host(sessions[index][0], pg_bin, sessions[index][2], context,
                                                   sealed[index][2], starts[index])
                    return report, round(time.monotonic() - started, 1)

                try:
                    verified = list(pool.map(verify, range(count)))
                except (NoAnswer, subprocess.TimeoutExpired) as error:
                    if not losing:  # every report of a judged stage must be checked
                        raise
                    clean_after_loss(cells)
                    return {**result, "seal": {
                        "outcome": "unchecked", "reason": f"sealed, report not checked: {error}",
                        "seal_request_ns": batch["seal_ns"], "fsynced_ns": max(at for at, _, _ in sealed)}}
            sealed = [(at, cpu, report) for (at, cpu, _), (report, _) in zip(sealed, verified, strict=True)]
            if any(report is None for _, _, report in sealed):
                result["seal"] = {"outcome": "wrong"}
            else:
                clock = sessions[0][0].clock
                if batch["clock"] != clock:
                    raise ValueError("the batch spans multiple measured clocks")
                result["seal"] = {"outcome": "verified", "seal_request_ns": batch["seal_ns"],
                                  "report_fsynced_ns": max(value for value, _, _ in sealed),
                                  "seal_clock": clock, "report_clock": clock,
                                  "cpu_with_seal_ns": sum(cpu for _, cpu, _ in sealed),
                                  "reports": [report for _, _, report in sealed]}
            # How long the independent check of each trial took, its wait included. Outside the seal clock.
            result["seal"]["verify_seconds"] = [seconds for _, seconds in verified]
        for cell in reversed(cells):
            cell.clean()
        return result


def build_binding(request, prepare=False):
    run_id = identity(request["run_id"])
    directory = Path("target") / "s006-builds" / run_id
    binary = directory / "tynbase"
    if prepare:
        directory.mkdir(mode=0o700, parents=True)
        built = release_build(directory, request["sha"])
    else:
        built = request["build"]["release"]
    if clean_head() != request["sha"] or sha(binary) != built["binary_sha256"] or built["sha"] != request["sha"]:
        raise ValueError("measured release binary or checkout changed")
    seeds = {mode: seed_receipt(seed_path(f"s006-{mode}")) for mode in MODES}
    return {"binary": str(binary), "release": built, "seeds": seeds}


def fixture_binding(request):
    work, _ = measured_cell(request["attempt"], request["port"], request["mode"])
    if request["fixture_seed"] != PROFILE_SEED:
        raise ValueError("the fixture seed differs from the pinned protocol")
    query = f"""SELECT json_build_object('rows', count(*), 'pinned', bool_and(
        id BETWEEN 1 AND 6160385 AND id <> 10
        AND pad = encode(sha512(convert_to('{PROFILE_SEED}:' || id, 'UTF8')), 'hex')
        AND status IS NOT DISTINCT FROM CASE WHEN id IN (7,8) THEN 0 WHEN id = 9 THEN NULL
        ELSE get_byte(sha512(convert_to('{PROFILE_SEED}:' || id, 'UTF8')), 0) % 4 END),
        'checksum',
        encode(sha256(string_agg(sha256(convert_to(row_to_json(orders)::text, 'UTF8')), ''::bytea ORDER BY id)), 'hex'))
        FROM public.orders;
    SELECT json_build_object('rows', count(*), 'checksum',
        encode(sha256(string_agg(sha256(convert_to(row_to_json(s006_unrelated)::text, 'UTF8')), ''::bytea ORDER BY id)), 'hex'))
        FROM public.s006_unrelated;"""
    raw = controller_sql(work / "socket", request["port"], Path(request["pg_bin"]), query, timeout=240)
    orders, unrelated = map(json.loads, raw.splitlines())
    if orders["rows"] != 6_160_384 or orders["pinned"] is not True or unrelated["rows"] != 100:
        raise ValueError("required fixture rows are missing")
    return {"orders": orders, "unrelated": unrelated}


def export_fixture(request):
    """Write the state a fresh clone of one seed holds before any workload."""
    mode = request["mode"]
    work, _ = measured_cell(request["attempt"], request["port"], mode)
    folder = (Path("target") / "s006-builds" / identity(request["run_id"])).resolve(strict=True)
    exports = {}
    for table, columns in EXPORTS.items():
        path = folder / f"before-{mode}-{table}.copy"
        with path.open("xb") as output:
            subprocess.run(
                [Path(request["pg_bin"]) / "psql", "-XqAtw", "-v", "ON_ERROR_STOP=1", "-U", "tyn_control",
                 "-h", work / "socket", "-p", str(request["port"]), "-d", DATABASE,
                 "-c", f"COPY (SELECT {columns} ORDER BY id) TO STDOUT"],
                check=True, stdout=output, stderr=subprocess.DEVNULL, timeout=600,
                env={"PATH": os.environ.get("PATH", os.defpath), "LC_ALL": "C"})
            output.flush()
            os.fsync(output.fileno())
        with path.open("rb") as written:
            count = sum(1 for _ in written)
        exports[table] = {"path": str(path), "sha256": sha(path), "rows": count}
    return exports


def prepare_build(request, directory):
    host, pg_bin = remote(request)
    build = host_call(host, "_prepare", request)
    private_json(directory / "build.json", build)
    fixtures, exports = {}, {}
    for mode in MODES:
        output = directory / f"fixture-{mode}"
        output.mkdir(mode=0o700)
        attempt = attempt_after(request["run_id"], f"fixture-{mode}")
        context = {**request, "attempt": attempt, "artifact_dir": str(output), "build": build}
        with ExitStack() as stack:
            cell, _ = start_cell(stack, context, host, pg_bin, mode, attempt, output, "cell")
            fixtures[mode] = host_call(host, "_fixture", {"attempt": cell.identity, "port": cell.port,
                                                        "mode": mode, "pg_bin": str(pg_bin),
                                                        "fixture_seed": request["fixture_seed"]})
            private_json(output / "fixture.json", fixtures[mode])
            exports[mode] = host_call(host, "_export", {"attempt": cell.identity, "port": cell.port, "mode": mode,
                                                       "pg_bin": str(pg_bin), "run_id": request["run_id"]})
            cell.clean()
    if any(value != fixtures["off"] for value in fixtures.values()):
        raise ValueError("capture modes do not have the same live fixture")
    private_json(directory / "fixture.json", fixtures["off"])
    private_json(directory / "before-export.json", exports)
    return build


def verified_build(request, directory):
    calibration = directory.parent.parent / "calibration"
    build = json.loads((calibration / "build.json").read_text())
    if not (calibration / "fixture.json").is_file():
        raise Pending("common seed fixture has not been verified")
    host, _ = remote(request)
    if host_call(host, "_binding", {**request, "build": build}) != build:
        raise ValueError("measured binary or seed changed since calibration")
    return build


def calibration(request, directory):
    request = {**request, "build": prepare_build(request, directory)}
    observations = []
    for clients in (8, 1):  # the client counts the rates are measured with
        output = directory / str(clients)
        output.mkdir(mode=0o700)
        context = {**request, "attempt": attempt_after(request["run_id"], clients),
                   "trials": 1, "mode": "off", "clients_per_trial": clients,
                   "artifact_dir": str(output)}
        result = run_trial(context, output)["load"]
        if result["outcome"] != "verified":
            raise Pending("the uncaptured saturation sweep did not finish")
        observations.append({"committed": len(result["latency_ns"]), "elapsed_ns": word_time(60),
                             "clients": clients})
    cleaned = cleanup(request)
    return {"complete": True, "samples": observations, **cleaned}


def owned_resources(attempt):
    identity(attempt)
    return {"dataset": f"tyn/workers/{attempt}", "scope": f"tyn-s006-{attempt}.scope",
            "socket": f"/tmp/tyn-cell-{attempt}/socket"}


def remaining_resources(attempts):
    names = {
        line.strip()
        for line in checked("sudo", "-n", "zfs", "list", "-H", "-r", "-o", "name", "tyn/workers").splitlines()
    }
    scopes = {
        line.split()[0] for line in
        checked("systemctl", "--user", "list-units", "--type=scope", "--no-legend", "--plain").splitlines()
        if line.split()
    }
    remaining = []
    for attempt in attempts:
        expected = owned_resources(attempt)
        socket = Path(expected["socket"])
        for kind, present in (("dataset", expected["dataset"] in names), ("scope", expected["scope"] in scopes),
                              ("socket", socket.parent.is_symlink() or socket.is_symlink()
                               or any(socket.glob(".s.PGSQL.*")))):
            if present:
                remaining.append({"attempt": attempt, "kind": kind, "resource": expected[kind],
                                  "state": "present"})
    return remaining


def cleanup(request):
    inventory = inventory_path(request)
    if inventory.is_symlink():
        raise ValueError("invalid trial inventory")
    if not inventory.exists():
        return {"absence_confirmed": True}
    rows = [json.loads(line) for line in inventory.read_text().splitlines()]
    if any(row["run"] != request["run_id"] for row in rows):
        raise ValueError("trial inventory belongs to another run")
    attempts = [row["attempt"] for row in rows if "attempt" not in request or row["leg"] == request["attempt"]]
    if not attempts:
        return {"absence_confirmed": True}
    host, _ = remote(request)
    expected = {attempt: owned_resources(attempt) for attempt in attempts}
    try:
        remaining = host_call(host, "_remaining", attempts)
        if not isinstance(remaining, list) or any(
            row["state"] != "present" or expected[row["attempt"]][row["kind"]] != row["resource"]
            for row in remaining
        ):
            raise ValueError("unexpected resources in the recovery probe")
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        remaining = [{"attempt": attempt, "kind": kind, "resource": path, "state": "unconfirmed"}
                     for attempt, paths in expected.items() for kind, path in paths.items()]
    result = {"absence_confirmed": not remaining, "remaining": remaining}
    if remaining:
        directory = Path(request["artifact_dir"])
        private_json(directory / "recovery.json", {
            **result, "run_id": request["run_id"], "leg": request.get("attempt"), "target": request.get("target", {}),
            "action": "Verify ownership and reclaim the listed resources on the measured host.",
        })
    return result


def references(request, directory):
    name = os.environ.get("TYN_S006_REFERENCES")
    path = Path(name or "/")
    if not name or not path.is_file() or path.is_symlink():
        raise Pending("the prior-build and P32 batch comparisons are missing")
    if f"{sha(path)}  {path.name}" not in path.with_name("SHA256SUMS").read_text().splitlines():
        raise Pending("the reference index has not been sealed")
    evidence = json.loads(path.read_text())
    for field, variable in (("previous", "TYN_S006_PREVIOUS"), ("release", "TYN_S006_RELEASE")):
        accepted = {key: os.environ.get(f"{variable}_{suffix}", "")
                    for key, suffix in (("sha", "SHA"), ("binary_sha256", "BINARY_SHA256"))}
        if (not re.fullmatch(r"[0-9a-f]{40}", accepted["sha"])
                or not re.fullmatch(r"[0-9a-f]{64}", accepted["binary_sha256"])
                or evidence.get("builds", {}).get(field) != accepted):
            raise Pending("reference pairs do not identify the designated accepted builds")
    manifest = evidence.get("artifacts")
    if not manifest:
        raise Pending("raw reference run evidence is missing")
    artifacts(path.parent, manifest)
    output = directory / "reference-raw"
    output.mkdir(mode=0o700)
    for name in manifest:
        copy_raw(path.parent / name, output / name)
    artifacts(output, manifest)
    copy_raw(path, directory / "reference-index.json")
    copy_raw(path.with_name("SHA256SUMS"), directory / "reference-SHA256SUMS")
    return evidence


def backend(operation, request):
    identity(request["run_id"])
    if "attempt" in request:
        identity(request["attempt"])
    directory = Path(request["artifact_dir"]).resolve(strict=True)
    if request["format"] != FORMAT or not directory.is_dir():
        raise ValueError("invalid S006 backend request")
    envelope = {key: request[key] for key in ("run_id", "attempt") if key in request}
    try:
        if operation == "calibration":
            verify_load_version(request)
            result = calibration(request, directory)
        elif operation == "trial":
            verify_load_version(request)
            build = verified_build(request, directory)
            exports = json.loads((directory.parent.parent / "calibration" / "before-export.json").read_text())
            result = run_trial({**request, "build": build, "before_export": exports[request["mode"]]}, directory)
        elif operation == "cleanup":
            result = cleanup(request)
        elif operation == "references":
            result = references(request, directory)
        else:
            raise ValueError("unknown measured backend operation")
        return {**result, **envelope, "status": "recorded"}
    except Pending as error:
        return {**envelope, "status": "pending", "reason": str(error)}


def main(args):
    if platform.system() != "Linux" or len(args) != 1:
        print("S006 backend requires a supplied Linux host and one operation", file=sys.stderr)
        return 2
    operation, = args
    try:
        # "_hold" keeps its input open, so it reads only the request line.
        request = json.loads(sys.stdin.readline()) if operation == "_hold" else json.load(sys.stdin)
        if operation == "_ledger":
            receipt = ledger_command(request)
        elif operation == "_clock":
            receipt = measured_clock()
        elif operation == "_hold":
            # The seal stops here, after its commit. Its caller is killed, which closes this session.
            print(json.dumps(ledger_command({**request, "action": "hold"})), flush=True)
            sys.stdin.read()
            return 0
        elif operation == "_publish_log":
            receipt = publish_log(request)
        elif operation == "_prepare":
            receipt = build_binding(request, prepare=True)
        elif operation == "_binding":
            receipt = build_binding(request)
        elif operation == "_verify":
            receipt = verify_on_host(request)
        elif operation == "_start_state":
            receipt = start_state(request)
        elif operation == "_export":
            receipt = export_fixture(request)
        elif operation == "_fixture":
            receipt = fixture_binding(request)
        elif operation == "_remaining":
            receipt = remaining_resources(request)
        else:
            receipt = backend(operation, request)
        print(json.dumps(receipt, allow_nan=False))
        return 0
    except (OSError, RuntimeError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as error:
        # The message and the frames go to the private log of the load host, never to a receipt.
        print(f"S006 backend unfinished ({type(error).__name__}: {error})", file=sys.stderr)
        traceback.print_exc(file=sys.stderr)
        return 4


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
