#!/usr/bin/env python3
"""Run the S006 K cases on fresh measured cells and grade the published reports.

prepare builds the exact revision on the measured host and writes context.json in a new run
folder. run provisions one cell per method and case, records its marker, opens the capture and calls
the independent drive command as: <drive> METHOD CASE <receipt root> --db DB --host-facts FILE. The
drive runs the case script and writes METHOD/CASE/truth.json under that root. This runner never runs
a case script itself. It then seals, publishes through ci/s006_backend.py and grades with
ci/s006_host.py. Without a matching truth.json the case is pending. It never repeats a recorded case
and never reads a case's expected outcome. K05-witness and K11-witness are sealed and get no report.
rowbranch does not run in a measured cell; see bench/rivals/pg_rowbranch.

The drive runs on this machine and connects as tyn_control through the cell's socket folder, so this
machine must be the measured host (use an SSH alias to itself). Keep the receipt root outside the checkout.

kill is the method command of the kill case: kill <method> --run-dir DIR {out} {attempt} {ack}.
The four protection cases run for the three trigger methods; "run --protections" runs only them. P-ledger and
P-function also give the drive the ledger table or trigger function of public.orders, and are not sealed.
P-replica and P-uncovered are sealed and graded from the product report.
The named cases N17, N21, N22 and N23 run the same way ("run --named"). N17 switches triggers off and N22
attacks the ledger, so neither runs for log.
G10 is a named case too. It and both N21 cases also get a capture-off cell, which has a truth.json and no report.
N21, N23 and G10 need their tables in the seed: see ci/s006_fixture.py.

"run --case kill-K01" holds the clone and gives this command to the drive, which starts it after the
script. It commits the SEAL marker on the measured host, writes {ack} and is killed before the read.
A second call finds {ack}, reads that attempt and writes {out} with whatever the read found.
Only the cell session of the log method can seal, so the runner sends it "seal hold" when the command
asks, and the command kills that session. Nothing can read its capture again: the verdict is UNKNOWN
unless a complete capture is there after all. The runner then stops the clone's server and destroys the
clone, which the dead session cannot do. kill-K01 runs only when it is named.

"run --r4" records the plain write rule instead, for K01 to K05: each on a capture-off clone, in a copy of its
database named tyn_r4_*, with bench/rivals/r4_prevention. It needs no drive and gives no product verdict.

Exit codes: 0 every requested case is recorded, 3 evidence is pending, 4 unfinished or not cleaned.
"""

import argparse
import json
import os
import platform
import select
import shlex
import signal
import subprocess
import sys
import tempfile
import time
import uuid
from contextlib import ExitStack
from pathlib import Path
from types import SimpleNamespace

from accept_s002 import clean_head
from accept_s006 import MODES, RIVALS, sha
from s006_backend import (DATABASE, attempt_after, cleanup, controller_sql, host_call, ledger, measured_cell, private_json,
                          remote, start_cell)
from s006_host import (K_CASES, NCASES, ROOT, Pending, attempt_id, bind_execution, bound_capture, case_policy, data, grade_capture,
                       grade_case, provision_record,
                       provision_trial, publish, report_case, same_identity)

KILLED = "tyn-s006-killed-attempt/1"
WITNESSES = ("K05-witness", "K11-witness")
SCENARIOS = (*sorted(K_CASES), *WITNESSES)
# The drive's extra option for a case that attacks a capture object, and how to find its name on the clone.
LEDGER = ("--ledger", "SELECT ledger_oid::regclass FROM tyn_capture.relations "
                      "WHERE relation_oid = 'public.orders'::regclass")
ATTACKED = {
    "P-ledger": LEDGER,
    "N22": LEDGER,
    "P-function": ("--function", "SELECT tgfoid::regproc FROM pg_trigger "
                                 "WHERE tgrelid = 'public.orders'::regclass AND tgname = 'tyn_capture_update'"),
}
REFUSED = ("P-ledger", "P-function")  # the database must refuse these, so there is nothing to seal
PROTECTIONS = (*REFUSED, "P-replica", "P-uncovered")
NAMED = ("N17", *sorted(NCASES), "G10")
OFF = ("N21-cascade", "N21-double_set_null", "G10")  # the judge reads a capture-off run of these
TRIGGER_ONLY = (*PROTECTIONS, "N17", "N22")  # the log method has no capture triggers and no ledger
R4_CASES = tuple(f"K{number:02}" for number in range(1, 6))
DRIVE_LIMIT_S = 1800
DRIVE_STOP_S = 60  # how long the drive may take to kill what it started
ACK_LIMIT_S = 600
RECLAIM_LIMIT_S = 240  # the longest seal and read, then the cell's own teardown
ERRORS = (OSError, RuntimeError, ValueError, KeyError, TypeError, subprocess.SubprocessError)


class Leftover(Exception):
    pass


def case_input(scenario):
    """The declared script's digest and its fault. Nothing else is used from the record."""
    if scenario in (*PROTECTIONS, *NAMED):
        return None, None  # grade_case checks the script of a named case against its public policy
    case = "K01" if scenario == "kill-K01" else scenario.removesuffix("-witness")
    digest = case_policy(case)[0]
    fault = data(ROOT / "fixtures/kcases" / f"{case.lower()}.json")["runs"][0].get("fault")
    if fault is not None and (fault["kind"] not in ("client_timeout_before_write", "client_timeout_after_commit")
                              or type(fault["timeout_ms"]) is not int or not 0 < fault["timeout_ms"] <= 60_000):
        raise Pending("this runner does not know the declared fault")
    return digest, fault


def flushed(request):
    """On the measured host: the flushed WAL position. Commits are synchronous, so it is at or after the script's."""
    work, _ = measured_cell(request["attempt"], request["port"], request["mode"])
    return controller_sql(work / "socket", request["port"], Path(request["pg_bin"]), "SELECT pg_current_wal_flush_lsn()")


def attacked_name(request):
    """On the measured host: the name the drive must try to reach."""
    work, _ = measured_cell(request["attempt"], request["port"], request["mode"])
    name = controller_sql(work / "socket", request["port"], Path(request["pg_bin"]), ATTACKED[request["scenario"]][1])
    if not name:
        raise ValueError("the seed has no such ledger object")
    return name


def reap(request):
    """On the measured host: what the killed log session would have done, for its own clone only."""
    work, dataset = measured_cell(request["attempt"], request["port"], "log")
    data_directory = Path(data(work / "measurement.json")["identity"]["data_directory"])
    if data_directory.parts[-2:] != (request["attempt"], "data"):
        raise ValueError("the recorded data directory is not this clone's")
    if (data_directory / "postmaster.pid").exists():
        subprocess.run([Path(request["pg_bin"]) / "pg_ctl", "-D", data_directory, "-m", "immediate", "-w", "stop"],
                       check=True, capture_output=True, timeout=120)
    subprocess.run(["sudo", "-n", "zfs", "destroy", dataset], check=True, capture_output=True, timeout=120)
    return {"status": "reaped"}


def drive(command, context, method, scenario, cell, pg_bin, output, extra=(), during=None):
    """Let the independent command run the script, then return its truth.json for this clone."""
    root, run_dir = Path(context["root"]), context["run_dir"]
    words = [*command, method, scenario, root, "--db", DATABASE, "--host-facts", Path(run_dir) / "host-facts.txt"]
    words += extra
    if scenario == "kill-K01":
        words += ["--ack-timeout", str(ACK_LIMIT_S), "--command", shlex.join(
            [sys.executable, "-B", str(Path(__file__).resolve()), "kill", method, "--run-dir", run_dir,
             "{out}", "{attempt}", "{ack}"])]
    with (output / "drive.log").open("xb") as log:
        process = subprocess.Popen(
            words, cwd=ROOT, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
            env={**os.environ, "PATH": f"{pg_bin}{os.pathsep}{os.environ.get('PATH', os.defpath)}",
                 "PGHOST": str(cell.socket), "PGPORT": str(cell.port), "PGUSER": "tyn_control"})
        try:
            until = time.monotonic() + DRIVE_LIMIT_S
            while during and process.poll() is None and time.monotonic() < until:
                during()
                time.sleep(0.1)
            code = process.wait(timeout=max(until - time.monotonic(), 0) if during else DRIVE_LIMIT_S)
        except BaseException:
            stop_drive(process)
            raise
    if code:
        raise Pending("the independent drive did not finish")
    path = root / method / scenario / "truth.json"
    truth = data(path)
    digest = case_input(scenario)[0]
    if ((truth["format"], truth["method"], truth["scenario"]) != ("tyn-s006-truth/1", method, scenario)
            or digest and truth["script_sha256"] != digest
            or not same_identity(cell.provision["identity"], truth["live_identity"])):
        raise Pending("truth.json belongs to another case, script or clone")
    return path


def stop_drive(process):
    """SIGTERM lets the drive kill what it started. The case is never sealed after this."""
    process.terminate()
    try:
        process.wait(timeout=DRIVE_STOP_S)
    except subprocess.TimeoutExpired:
        pass
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()


def reclaim(request, limit=RECLAIM_LIMIT_S):
    """Wait until every resource this request reserved is gone. Leftovers stop the whole run."""
    recovery = Path(request["artifact_dir"]) / "recovery.json"
    until = time.monotonic() + limit
    while True:
        recovery.unlink(missing_ok=True)
        try:
            if cleanup(request)["absence_confirmed"]:
                return
        except Exception as error:
            private_json(recovery, {"absence_confirmed": False, "run_id": request["run_id"],
                                    "leg": request.get("attempt"), "target": request.get("target", {}),
                                    "error": type(error).__name__,
                                    "action": "Cleanup failed. Check this run's resources on the measured host."})
            raise Leftover(f"cleanup failed; see {recovery}") from error
        if time.monotonic() >= until:
            raise Leftover(f"resources remain or could not be checked; see {recovery}")
        time.sleep(2)


def copy_remote(cell, source, target):
    with target.open("xb") as output:
        subprocess.run(cell.host.command("cat", "--", source), check=True, stdout=output,
                       stderr=subprocess.DEVNULL, timeout=600)
        output.flush()
        os.fsync(output.fileno())


def copy_report(cell, output):
    """The report, and the binding that its publisher wrote beside it."""
    for name in ("report.json", "report-binding.json"):
        copy_remote(cell, cell.socket.parent / name, output / name)


def request_for(context, method, scenario, leg):
    return {**context, "attempt": leg, "artifact_dir": str(Path(context["run_dir"]) / method / scenario)}


def run_case(context, method, scenario, command):
    """One case on its own cell, from clone to confirmed teardown. Returns the report, if the case has one."""
    leg = uuid.uuid4().hex
    request = request_for(context, method, scenario, leg)
    host, pg_bin = remote(request)
    fault = case_input(scenario)[1]
    root, output = Path(context["root"]), Path(request["artifact_dir"])
    output.mkdir(mode=0o700, parents=True)
    try:
        with ExitStack() as stack:
            cell, _ = start_cell(stack, request, host, pg_bin, method, attempt_after(leg, 0), output, "cell")
            # The drive chooses the case attempt. grade binds it from truth.json.
            provision_trial(root, method, scenario, None, output / "cell.json")
            cells, extra = [cell], {}
            if method == "key":
                scratch, _ = start_cell(stack, request, host, pg_bin, method, attempt_after(leg, "seed-0"), output,
                                        "scratch")
                cells.append(scratch)
                ledger(scratch, pg_bin, method, "fence")
                extra = {"scratch": scratch.identity, "scratch_port": scratch.port}
            if method in RIVALS:
                ledger(cell, pg_bin, method, "open")
            during, killed = None, method == "log" and scenario == "kill-K01"
            if scenario == "kill-K01":
                private_json(output / "held.json", {**extra, "work": str(cell.socket.parent)})
            if killed:
                def during(wanted=output / "seal-wanted.json", held=output / "seal-held.json"):
                    if wanted.exists() and not held.exists():
                        publish(held, {"pid": cell.command_response("seal hold", "held")["pid"]})
            words = []
            if scenario in ATTACKED:
                name = host_call(host, "_attacked", {"attempt": cell.identity, "port": cell.port, "mode": method,
                                                     "pg_bin": str(pg_bin), "scenario": scenario},
                                 program="ci/s006_cases.py")
                words = [ATTACKED[scenario][0], name]
            try:
                truth = drive(command, context, method, scenario, cell, pg_bin, output, words, during)
            finally:
                if killed and (output / "seal-held.json").exists():
                    host_call(host, "_reap", {"attempt": cell.identity, "port": cell.port, "pg_bin": str(pg_bin)},
                              program="ci/s006_cases.py")
            if scenario not in ("kill-K01", *REFUSED) and method != "off":
                if method == "log":
                    cell.command_response("seal client_timeout" if fault else "seal", "sealed")
                    host_call(host, "_publish_log", {"attempt": cell.identity, "port": cell.port})
                else:
                    try:
                        ledger(cell, pg_bin, method, "seal", **extra)
                    except ValueError:
                        pass  # A reader that cannot prove coverage still publishes a bound, incomplete report.
                copy_report(cell, output)
            for running in reversed(cells):
                if not killed:
                    running.clean()
    finally:
        reclaim(request)
    if scenario not in (*K_CASES, *NAMED, *PROTECTIONS) or scenario in REFUSED or method == "off":
        return None
    return data(grade_case(root, method, scenario, output / "report.json", truth))


def r4_case(context, scenario):
    """One K script against the plain write rule, on a database copy inside a capture-off clone."""
    leg = uuid.uuid4().hex
    request = request_for(context, "r4", scenario, leg)
    host, pg_bin = remote(request)
    output = Path(request["artifact_dir"])
    output.mkdir(mode=0o700, parents=True)
    env = {"PATH": f"{pg_bin}{os.pathsep}{os.environ.get('PATH', os.defpath)}", "LC_ALL": "C",
           "HOME": os.environ.get("HOME", "")}
    result = output / "result.json"
    try:
        with ExitStack() as stack:
            cell, _ = start_cell(stack, request, host, pg_bin, "off", attempt_after(leg, 0), output, "cell")
            database = f"tyn_r4_{leg}"
            subprocess.run([pg_bin / "psql", "-XqAtw", "-v", "ON_ERROR_STOP=1", "-h", cell.socket, "-p",
                            str(cell.port), "-U", "tyn_control", "-d", "postgres", "-c",
                            f'CREATE DATABASE "{database}" TEMPLATE "{DATABASE}"'],
                           env=env, check=True, capture_output=True, timeout=900)
            (output / "service.conf").write_text(
                f"[r4]\nhost={cell.socket}\nport={cell.port}\nuser=tyn_control\ndbname={database}\n")
            # Its exit code says only whether there is an observation. report_case reads that from the result.
            with (output / "r4.log").open("xb") as log:
                subprocess.run([sys.executable, "-B", "bench/rivals/r4_prevention/run.py", scenario.lower(),
                                "--service", "r4", "--host-facts", Path(context["run_dir"]) / "host-facts.txt",
                                "--output", result], cwd=ROOT, stdin=subprocess.DEVNULL, stdout=log,
                               stderr=subprocess.STDOUT, env={**env, "PGSERVICEFILE": str(output / "service.conf")},
                               timeout=900)
            cell.clean()
    finally:
        reclaim(request)
    (output / "SHA256SUMS").write_text(f"{sha(result)}  {result.name}\n")
    return data(report_case(Path(context["root"]), "r4", scenario, result))


def run_r4(context):
    summary = Path(context["run_dir"]) / "kcases.json"
    rows = data(summary) if summary.exists() else {}
    for scenario in R4_CASES:
        key = f"r4/{scenario}"
        if key in rows:
            continue
        row = {"status": "pending"}
        try:
            if (Path(context["run_dir"]) / "r4" / scenario).exists():
                reclaim_run(context)
                raise Pending("an earlier run of this case was interrupted")
            report = r4_case(context, scenario)
            row.update(status="recorded", prevention_verdict=report["prevention_verdict"],
                       setup_seconds=report["setup_seconds"])
        except (Leftover, Pending) as error:
            row["reason"] = str(error)
            if isinstance(error, Leftover):
                raise
        except ERRORS as error:
            row["reason"] = f"the case did not finish ({type(error).__name__})"
        finally:
            rows[key] = row
            publish(summary, rows, extend=True)
            print(f"{key}: {row.get('prevention_verdict') or row['status']}", flush=True)
    return rows


def reclaim_run(context):
    """The leg of an interrupted case is not known, so check everything this run reserved."""
    folder = Path(context["run_dir"]) / "reclaim"
    folder.mkdir(mode=0o700, exist_ok=True)
    reclaim({**context, "artifact_dir": str(folder)})


def planned(methods, scenarios):
    """The (method, scenario) runs that run_all makes for these methods and scenarios."""
    return [(method, scenario) for method in ("off", *methods) for scenario in scenarios
            if (scenario in OFF if method == "off" else scenario not in TRIGGER_ONLY or method in RIVALS)]


def run_all(context, methods, scenarios, command):
    summary = Path(context["run_dir"]) / "kcases.json"
    rows = data(summary) if summary.exists() else {}
    for method, scenario in planned(methods, scenarios):
        key = f"{method}/{scenario}"
        if key in rows:
            continue
        row = {"status": "pending"}
        try:
            if (Path(context["run_dir"]) / method / scenario).exists():
                reclaim_run(context)
                raise Pending("an earlier run of this case was interrupted")
            report = run_case(context, method, scenario, command)
            if report is None:
                row["status"] = "witnessed" if scenario in WITNESSES else "driven"
            else:
                row.update(status="graded", **{name: report[name] for name in ("verdict", "reason", "note")})
        except (Leftover, Pending) as error:
            row["reason"] = str(error)
            if isinstance(error, Leftover):
                raise
        except ERRORS as error:
            row["reason"] = f"the case did not finish ({type(error).__name__})"
        except BaseException as error:
            row["reason"] = f"interrupted ({type(error).__name__})"
            raise
        finally:
            rows[key] = row
            publish(summary, rows, extend=True)
            print(f"{key}: {row.get('verdict') or row['status']}", flush=True)
    return rows


def hold_seal(host, request):
    """Commit the SEAL marker on the measured host and keep that call open until this process dies."""
    command = host.command("target/pins/python/bin/python3", "-B", "ci/s006_backend.py", "_hold")
    process = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                               text=True)
    process.stdin.write(json.dumps(request) + "\n")
    process.stdin.flush()
    if not select.select([process.stdout], [], [], 265)[0]:
        process.kill()
        raise Pending("the measured seal did not reach its commit")
    if json.loads(process.stdout.readline() or "{}").get("status") != "held":
        process.kill()
        raise Pending("the measured seal did not reach its commit")
    return process


def recover(context, method, request, attempt, folder, work):
    """Read the killed attempt again. Every part of the answer comes from what that read found."""
    host, _ = remote(context)
    if method == "log":
        found = host_call(host, "_publish_log", {"attempt": request["attempt"], "port": request["port"],
                                                 "may_be_missing": True})
    else:
        found = host_call(host, "_ledger", {**request, "action": "read"})
    if found.get("status") == "unread":
        return {"status": "incomplete", "verdict": "UNKNOWN", "reason": found["reason"]}
    with tempfile.TemporaryDirectory(dir=folder) as copied:
        copied = Path(copied)
        copy_report(SimpleNamespace(host=host, socket=work / "socket", mode=method,
                                    identity=request["attempt"]), copied)
        binding = bind_execution(Path(context["root"]), method, "kill-K01", attempt)
        (copied / "cell.json").write_text(json.dumps(binding["provision"]))
        capture = bound_capture(binding, copied / "report.json")
        _, allowed, goal = case_policy("kill-K01")
        verdict, reason, touched = grade_capture(capture, allowed, goal)
    result = {"status": "incomplete" if found.get("status") == "incomplete" else "complete", "verdict": verdict,
              "reason": reason or found.get("reason")}
    if verdict != "UNKNOWN":
        result["touched"] = touched
    return result


def kill(context, method, out, attempt, ack):
    attempt_id(attempt)
    marker = data(provision_record(Path(context["root"]), method, "kill-K01"))
    if marker["attempt"] not in (None, attempt):
        raise ValueError("the clone belongs to another attempt")
    folder = Path(context["run_dir"]) / method / "kill-K01"
    request = {"attempt": marker["capture_attempt"], "port": marker["provision"]["port"], "mode": method,
               **data(folder / "held.json")}
    work = Path(request.pop("work"))
    host, pg_bin = remote(context)
    request["pg_bin"] = str(pg_bin)
    if ack.exists():
        committed = data(ack)
        if committed["attempt"] != attempt:
            raise ValueError("the acknowledgement belongs to another attempt")
        publish(out, {
            "format": KILLED, "attempt": attempt, "capture_attempt": marker["capture_attempt"],
            "method": method, "scenario": "kill-K01", "commit_lsn": committed["commit_lsn"],
            **recover(context, method, request, attempt, folder, work)})
        return
    if method == "log":
        publish(folder / "seal-wanted.json", {})
        until = time.monotonic() + ACK_LIMIT_S
        while not (folder / "seal-held.json").exists():
            if time.monotonic() >= until:
                raise Pending("the cell session did not hold the seal")
            time.sleep(0.1)
        pid = data(folder / "seal-held.json")["pid"]
        if type(pid) is not int or pid <= 1:
            raise ValueError("the cell session gave no process id")
        subprocess.run(host.command("kill", "-KILL", str(pid)), check=True, capture_output=True, timeout=30)
        held = None
    else:
        held = hold_seal(host, request)
    try:
        position = host_call(host, "_flushed", {name: request[name] for name in ("attempt", "port", "mode", "pg_bin")},
                             program="ci/s006_cases.py")
        publish(ack, {"attempt": attempt, "commit_lsn": position})
        if held:
            held.wait(timeout=ACK_LIMIT_S)
        else:
            time.sleep(ACK_LIMIT_S)  # the drive kills this call's process group once it has {ack}
    finally:
        if held:
            held.kill()
    raise Pending("this call was not killed")


def prepare(options):
    run_dir, root = options.run_dir.resolve(), options.root.resolve()
    facts = options.host_facts.read_bytes()
    if not facts.strip():
        raise ValueError("the measured host facts are empty")
    context = {"run_id": uuid.uuid4().hex, "sha": clean_head(), "root": str(root), "run_dir": str(run_dir),
               "target": {"measured_alias": options.measured, "remote_root": options.remote_root,
                          "pg_bin": options.pg_bin}}
    host, _ = remote(context)
    run_dir.mkdir(mode=0o700, parents=True)
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    (run_dir / "host-facts.txt").write_bytes(facts)
    context["host_facts_sha256"] = sha(run_dir / "host-facts.txt")
    context["build"] = host_call(host, "_prepare", context)
    private_json(run_dir / "context.json", context)


def load_context(run_dir):
    context = data(run_dir.resolve() / "context.json")
    if clean_head() != context["sha"] or host_call(remote(context)[0], "_binding", context) != context["build"]:
        raise ValueError("the checkout, measured binary or a seed changed since prepare")
    return context


def main(args):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("_flushed")
    commands.add_parser("_attacked")
    commands.add_parser("_reap")
    for name in ("prepare", "run", "kill"):
        command = commands.add_parser(name)
        command.add_argument("--run-dir", type=Path, required=True)
        if name == "prepare":
            command.add_argument("--root", type=Path, required=True, help="receipt root of ci/s006_host.py")
            command.add_argument("--measured", required=True, help="SSH alias of the measured host")
            command.add_argument("--remote-root", required=True, help="absolute clean checkout on the measured host")
            command.add_argument("--host-facts", type=Path, required=True)
            command.add_argument("--pg-bin", default="/usr/lib/postgresql/18/bin")
        elif name == "run":
            command.add_argument("--method", action="append", choices=MODES[1:])
            command.add_argument("--case", action="append", choices=(*SCENARIOS, *PROTECTIONS, *NAMED, "kill-K01"))
            command.add_argument("--protections", action="store_true", help="only the four P cases")
            command.add_argument("--named", action="store_true", help="only N17, N21, N22, N23 and G10")
            command.add_argument("--r4", action="store_true", help="only the plain write rule, K01 to K05")
            command.add_argument("--drive", type=shlex.split,
                                 help="independent command, called with METHOD CASE DIR and options added")
        else:
            command.add_argument("method", choices=MODES[1:])
            command.add_argument("out", type=Path)
            command.add_argument("attempt")
            command.add_argument("ack", type=Path)
    options = parser.parse_args(args)
    if options.command == "run" and not (options.r4 or options.drive):
        parser.error("--drive is needed for every case except --r4")
    if platform.system() != "Linux":
        print("S006 cases need a supplied Linux host", file=sys.stderr)
        return 2
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(4))
    try:
        if options.command == "_flushed":
            print(json.dumps(flushed(json.load(sys.stdin))))
        elif options.command == "_reap":
            print(json.dumps(reap(json.load(sys.stdin))))
        elif options.command == "_attacked":
            print(json.dumps(attacked_name(json.load(sys.stdin))))
        elif options.command == "prepare":
            prepare(options)
        else:
            context = load_context(options.run_dir)
            if options.command == "kill":
                kill(context, options.method, options.out.absolute(), options.attempt, options.ack.absolute())
            else:
                wanted = ((*PROTECTIONS,) if options.protections else ()) + (NAMED if options.named else ())
                wanted = wanted or options.case or (*SCENARIOS, *PROTECTIONS, *NAMED)
                rows = run_r4(context) if options.r4 else run_all(context, options.method or MODES[1:], wanted,
                                                                  options.drive)
                return 3 if any(row["status"] == "pending" for row in rows.values()) else 0
        return 0
    except (Pending, Leftover) as error:
        print(f"S006 case evidence {'pending' if isinstance(error, Pending) else 'unfinished'}: {error}", file=sys.stderr)
        return 3 if isinstance(error, Pending) else 4
    except ERRORS as error:
        print(f"S006 cases unfinished ({type(error).__name__})", file=sys.stderr)
        return 4


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
