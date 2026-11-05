#!/usr/bin/env python3
"""S006 host adapter for TYN_S006_BACKEND.

Both hosts need the pinned toolchain. On the measured host prepare
seeds/s006-{off,log,key,append,summary}.json from the same fixture and build
target/release/tynbase. The SSH account must be the seed owner and support a
user systemd scope. Workload connections use a private forwarded Unix socket.

TYN_S006_ORACLE_DIR holds independently generated per-report receipts.
TYN_S006_REFERENCES names the separately measured reference JSON. Evidence
that has not been supplied leaves the affected result pending. Set
TYN_S006_PREVIOUS_SHA and TYN_S006_RELEASE_SHA to the accepted reference builds.
"""

import hashlib
import json
import os
import platform
import re
import select
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack, contextmanager
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace

from accept_s003 import CellRun, Remote, attempt_path, checked, recorded_dataset
from accept_s006 import FORMAT, MODES, sha

DATABASE = "tyn_orders"
ID = re.compile(r"[0-9a-f]{32}")


class Pending(Exception):
    pass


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


class Measurement(CellRun):
    def __init__(self, host, pg_bin, mode, attempt, log):
        self.identity = identity(attempt)
        self.host = host
        self.log = log
        self.mode = mode
        name = f"tyn-s006-{self.identity}.scope"
        super().__init__(host.command(
            "systemd-run", "--user", "--scope", "--quiet", f"--unit={name}",
            "env", f"TYN_PG_BIN={pg_bin}", f"PGDATABASE={DATABASE}",
            "target/release/tynbase", "cell", "session", "--seed", f"s006-{mode}",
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
                or not isinstance(event["clock"], str)):
            raise ValueError("cell returned another trial's resources")
        self.socket, self.port, self.clock = socket, event["port"], event["clock"]
        return event["dataset"]

    def command_response(self, name, expected, timeout=240):
        self.watch.write(f"{name}\n".encode())
        self.watch.flush()
        until = time.monotonic() + timeout
        while b"\n" not in self.pending:
            remaining = until - time.monotonic()
            if remaining <= 0 or not select.select([self.process.stdout], [], [], remaining)[0]:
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
    command = ["ssh", "-T", "-N", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10",
               "-o", "ExitOnForwardFailure=yes", "-o", "StreamLocalBindUnlink=no",
               "-L", f"{socket}:{destination}", "--", cell.host.settings.measured]
    process = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                               stderr=subprocess.DEVNULL)
    try:
        until = time.monotonic() + 10
        while not socket.is_socket():
            if process.poll() is not None or time.monotonic() >= until:
                raise RuntimeError("private load socket was not established")
            time.sleep(0.02)
        yield
    finally:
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
            if first_ns <= at < last_ns:
                if fields[2] in ("skipped", "failed"):
                    unavailable += 1
                else:
                    reported = int(fields[2])
                    lag = int(fields[6]) if throttled else 0
                    if lag < 0 or reported <= lag:
                        raise ValueError("invalid pgbench latency and scheduling lag")
                    values.append((reported - lag) * 1000)
    return values, unavailable


def word_time(seconds):
    return int(seconds * 1_000_000_000)


def pgbench_command(pg_bin, socket, port, script, directory, clients, rate, stop, seed):
    command = [pg_bin / "pgbench", "-n", "-h", socket, "-p", str(port), "-U", "tyn_agent", "-f", script,
               "-c", str(clients), "-j", str(clients), "--max-tries=1", "--random-seed", str(seed),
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
            limit = duration + warmup + 20 if duration is not None else 900
            if process.wait(timeout=max(1, limit - (time.monotonic() - start))):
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


def controller_sql(socket, port, pg_bin, sql):
    result = subprocess.run(
        [pg_bin / "psql", "-XqAtw", "-v", "ON_ERROR_STOP=1", "-U", "tyn_control",
         "-h", socket, "-p", str(port), "-d", DATABASE, "-f", "-"],
        input=sql, capture_output=True, text=True, timeout=15,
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


def ledger_command(request):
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
    if action not in ("open", "seal"):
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
    start = time.monotonic_ns()
    if action == "seal":
        fence(sql)
    sql(
        "BEGIN; SET LOCAL synchronous_commit = on; SET LOCAL log_min_error_statement = panic; "
        "INSERT INTO tyn_capture.markers(kind, attempt_id, generation, nonce, boot_id, pool_load_guid, server_start) "
        f"VALUES ('{action.upper()}', '{attempt}'::uuid, 0, decode('{nonce.hex()}', 'hex'), "
        f"'{boot}'::uuid, {guid}, pg_postmaster_start_time()); COMMIT;"
    )
    if action == "open":
        return {"status": "open"}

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
    output = subprocess.run(
        [sys.executable, "-B", f"bench/rivals/{reader}/read.py", "--sealed-service", "sealed",
         *(["--seed-service", "seed"] if mode == "key" else []),
         "--catalog", work / "postgresql.capture-catalog.json", "--attempt", attempt, "--generation", "0",
         "--nonce-file", nonce_path, "--boot-id", boot, "--pool-load-guid", str(guid),
         "--output", work / "report.json"],
        text=True, capture_output=True, timeout=240,
        env={"PATH": f"{pg_bin}{os.pathsep}{os.environ.get('PATH', os.defpath)}",
             "LC_ALL": "C", "PGSERVICEFILE": str(service)},
    )
    if output.returncode:
        raise ValueError("trigger reader did not publish complete evidence")
    observed = json.loads(output.stdout)
    if not start < observed["report_fsynced_monotonic_ns"] or host_binding(dataset.split("/", 1)[0]) != (boot, guid):
        raise ValueError("measured host clock or pool changed at seal")
    return {"status": "sealed", "seal_ns": start, "fsynced_ns": observed["report_fsynced_monotonic_ns"],
            "clock": boot}


def ledger(cell, pg_bin, mode, action, **extra):
    command = cell.host.command("target/pins/python/bin/python3", "-B", "ci/s006_backend.py", "_ledger")
    request = {"attempt": cell.identity, "port": cell.port, "pg_bin": str(pg_bin),
               "mode": mode, "action": action, **extra}
    result = subprocess.run(command, input=json.dumps(request), capture_output=True, text=True, timeout=265)
    if result.returncode:
        raise ValueError(f"measured ledger {action} did not finish")
    return json.loads(result.stdout)


def read_report(cell, directory, context):
    path = directory / "report.json"
    command = cell.host.command("cat", "--", cell.socket.parent / "report.json")
    with path.open("xb") as report:
        subprocess.run(command, check=True, stdout=report, stderr=subprocess.DEVNULL, timeout=90)
        report.flush()
        os.fsync(report.fileno())
    stamp = {"run_id": context["run_id"], "attempt": cell.identity, "report_sha256": sha(path)}
    source = os.environ.get("TYN_S006_ORACLE_DIR")
    oracle = Path(source or "/") / f"{cell.identity}.json"
    if not source or not oracle.is_file() or oracle.is_symlink():
        raise Pending("independent per-report verification is missing")
    evidence = oracle.read_bytes()
    observed = json.loads(evidence)
    if any(observed[key] != value for key, value in stamp.items()):
        raise Pending("independent verification identifies different report bytes")
    if observed["status"] != "match":
        if observed["status"] == "mismatch":
            return None
        raise Pending("independent verification is unresolved")
    verification = directory / "oracle.json"
    with verification.open("xb") as output:
        output.write(evidence)
        output.flush()
        os.fsync(output.fileno())
    return {**stamp, "oracle_sha256": sha(verification)}


def counted_update(table, assignment, predicate, count):
    return (f"WITH changed AS (UPDATE public.{table} SET {assignment} WHERE {predicate} RETURNING 1)\n"
            f"SELECT 1 / (count(*) = {count})::integer FROM changed;\n")


def load(cellspec, request, index, directory, local, parallel):
    stage = request["stage"]
    script = directory / "work.sql"
    rate = None if stage == "calibration" else request["offered_rate"] / parallel
    pg_bin = load_bin(request)
    seed = request.get("fixture_seed", 20260926) + 32 * request.get("pair", 0) + index
    update_order = counted_update("orders", "status = 1 - status", "id = :key", 1)
    if stage in ("P1", "calibration"):
        script.write_text("\\set key random(1, 100)\n" + update_order)
        duration = request.get("duration_seconds", 60)
        warmup = request.get("warmup_seconds", 15)
        clients = request.get("clients_per_trial", 8)
        command = pgbench_command(pg_bin, local, cellspec.port, script, directory, clients, rate,
                                  ["-T", str(duration + warmup)], seed)
        return run_pgbench(command, directory, cellspec, duration, warmup, request.get("checkpoint_at_share"))
    if stage == "wide_rows":
        script.write_text(counted_update("orders", "pad = repeat('x', 2048)", "id BETWEEN 1 AND 1000000", 1000000))
        transactions = 1
    elif stage == "hot_key":
        script.write_text(counted_update("orders", "status = 1 - status", "id = 1", 1))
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
                           + counted_update("s006_unrelated", "status = 1 - status", "id = :key", 1))
    side_command = pgbench_command(pg_bin, local, cellspec.port, side_script, side, 1, float(unrelated_rate),
                                   ["-T", "900"], seed + 1)
    with (side / "pgbench.log").open("xb") as log:
        side_process = subprocess.Popen(side_command, stdout=log, stderr=subprocess.STDOUT)
        try:
            result = run_pgbench(command, directory, cellspec)
            if side_process.poll() is not None:
                raise ValueError("the unrelated workload ended before the measured trial")
            return result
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
    cell = stack.enter_context(Measurement(host, pg_bin, mode, attempt, directory / f"{label}.stderr"))
    dataset = cell.verify_ready()
    private_json(directory / f"{label}.json", {"dataset": dataset, "attempt": attempt, "clock": cell.clock})
    return cell, dataset


def run_trial(context, directory):
    mode, count = context["mode"], context["trials"]
    leg = identity(context["attempt"])
    if mode not in MODES or type(count) is not int or count not in (1, 8):
        raise ValueError("unknown production trial shape")
    host, pg_bin = remote(context)
    cells, clones, sessions = [], [], []
    with ExitStack() as stack:
        for index in range(count):
            output = directory / str(index)
            output.mkdir(mode=0o700)
            attempt = attempt_after(leg, index)
            cell, dataset = start_cell(stack, context, host, pg_bin, mode, attempt, output, "cell")
            scratch = None
            if mode == "key":
                scratch, _ = start_cell(stack, context, host, pg_bin, mode, attempt_after(leg, f"seed-{index}"),
                                        output, "scratch")
                cells.append(scratch)
                ledger(scratch, pg_bin, mode, "fence")
            if mode in ("key", "append", "summary"):
                ledger(cell, pg_bin, mode, "open")
            local = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="s006-", dir="/tmp")))
            stack.enter_context(tunnel(cell, local))
            cells.append(cell)
            clones.append(dataset)
            sessions.append((cell, scratch, output, local))

        with ThreadPoolExecutor(max_workers=count) as pool:
            loads = list(pool.map(
                lambda index: load(sessions[index][0], context, index, sessions[index][2], sessions[index][3], count),
                range(count),
            ))
        for (_, _, output, _), sample in zip(sessions, loads, strict=True):
            private_json(output / "load.json", {key: value for key, value in sample.items() if key != "latency_ns"})

        latencies = [value for sample in loads for value in sample["latency_ns"]]
        skipped = sum(sample["skipped"] for sample in loads)
        if not latencies or skipped:
            return {"prepared": {"clock": sessions[0][0].clock, "clones": clones},
                    "load": {"outcome": "censored", "deadline_ns": word_time(1)}}
        observed = {"outcome": "verified", "latency_ns": latencies, "committed_rows": len(latencies),
                    "offered_rate": context.get("offered_rate"),
                    **{key: sum(sample[key] for sample in loads) for key in ("cpu_ns", "wal_bytes")}}
        if context["stage"] not in ("calibration", "P1", "wide_rows"):
            required = 100_000 if context["stage"] == "hot_key" else context.get("touched_keys", 10_000)
            if any(len(sample["latency_ns"]) != required for sample in loads):
                return {"prepared": {"clock": sessions[0][0].clock, "clones": clones},
                        "load": {"outcome": "censored", "deadline_ns": word_time(900)}}

        def seal(index):
            cell, scratch, output, _ = sessions[index]
            if mode == "log":
                stamped = cell.command_response("seal", "sealed")
            else:
                extra = {} if scratch is None else {"scratch": scratch.identity, "scratch_port": scratch.port}
                stamped = ledger(cell, pg_bin, mode, "seal", **extra)
            if stamped["clock"] != cell.clock or stamped["fsynced_ns"] <= stamped["seal_ns"]:
                raise ValueError("incomplete or inconsistent measured seal timing")
            private_json(output / "seal-clock.json", stamped)
            final = cell.command_response("stats", "stats")["cpu_ns"]
            if final < loads[index]["cpu_end_ns"]:
                raise ValueError("the trial CPU counter reset during seal")
            cpu = loads[index]["cpu_ns"] + final - loads[index]["cpu_end_ns"]
            return stamped["fsynced_ns"] - stamped["seal_ns"], cpu, read_report(cell, output, context)

        result = {"prepared": {"clones": clones, "clock": sessions[0][0].clock}, "load": observed}
        if mode != "off":
            with ThreadPoolExecutor(max_workers=count) as pool:
                sealed = list(pool.map(seal, range(count)))
            if any(report is None for _, _, report in sealed):
                result["seal"] = {"outcome": "wrong"}
            else:
                clock = sessions[0][0].clock
                if any(cell.clock != clock for cell, _, _, _ in sessions):
                    raise ValueError("the batch spans multiple measured clocks")
                result["seal"] = {"outcome": "verified", "seal_request_ns": 0,
                                  "report_fsynced_ns": max(value for value, _, _ in sealed),
                                  "seal_clock": clock, "report_clock": clock,
                                  "cpu_with_seal_ns": sum(cpu for _, cpu, _ in sealed),
                                  "reports": [report for _, _, report in sealed]}
        for cell in reversed(cells):
            cell.clean()
        return result


def calibration(request, directory):
    observations = []
    for clients in (8, 16, 32):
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


def absent(attempts):
    names = {
        line.strip()
        for line in checked("sudo", "-n", "zfs", "list", "-H", "-r", "-o", "name", "tyn/workers").splitlines()
    }
    scopes = {
        line.split()[0] for line in
        checked("systemctl", "--user", "list-units", "--type=scope", "--no-legend", "--plain").splitlines()
        if line.split()
    }
    for attempt in attempts:
        identity(attempt)
        if f"tyn/workers/{attempt}" in names or f"tyn-s006-{attempt}.scope" in scopes:
            return False
        path = Path("/tmp") / f"tyn-cell-{attempt}"
        if path.is_symlink():
            return False
        if path.exists():
            recorded_dataset(attempt_path(attempt), attempt)
            if any((path / "socket").glob(".s.PGSQL.*")):
                return False
    return True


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
    proc = subprocess.run(host.command("target/pins/python/bin/python3", "-B", "ci/s006_backend.py", "_absent"),
                          capture_output=True, check=True, text=True, input=json.dumps(attempts), timeout=30)
    return {"absence_confirmed": json.loads(proc.stdout) is True}


def references():
    name = os.environ.get("TYN_S006_REFERENCES")
    path = Path(name or "/")
    if not name or not path.is_file() or path.is_symlink():
        raise Pending("the prior-build and P32 batch comparisons are missing")
    evidence = json.loads(path.read_text())
    for field, variable in (("previous_sha", "TYN_S006_PREVIOUS_SHA"), ("release_sha", "TYN_S006_RELEASE_SHA")):
        accepted = os.environ.get(variable, "")
        if not re.fullmatch(r"[0-9a-f]{40}", accepted) or evidence.get(field) != accepted:
            raise Pending("reference pairs do not identify the designated accepted builds")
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
            result = run_trial(request, directory)
        elif operation == "cleanup":
            result = cleanup(request)
        elif operation == "references":
            result = references()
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
        request = json.load(sys.stdin)
        if operation == "_ledger":
            receipt = ledger_command(request)
        elif operation == "_absent":
            receipt = absent(request)
        else:
            receipt = backend(operation, request)
        print(json.dumps(receipt, allow_nan=False))
        return 0
    except (OSError, RuntimeError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as error:
        print(f"S006 backend unfinished ({type(error).__name__})", file=sys.stderr)
        return 4


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
