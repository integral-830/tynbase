#!/usr/bin/env python3
"""Run the measured S006 stages for ci/accept_s006.py.

TYN_S006_BACKEND names an absolute executable on the load host. It takes
one operation argument and a JSON request on stdin, and emits one JSON
response on stdout. It owns the measured-host inventory for each run_id
and must record ownership before creating a resource. Every response
echoes run_id and, for a leg, attempt. Use status=recorded on success,
or status=pending when the necessary evidence is unavailable. Operations are:

calibration: run capture off to saturation at 8 clients and at 1 client, and
return complete=true and samples of clients, committed and elapsed_ns.
trial: provision fresh, authenticated clones and run the load and seal
before releasing the sessions. The prepared record includes distinct
clone identities and the measured host clock ID. The load record includes outcome
(verified, wrong or censored). P1 returns offered_rate, latency_ns (one
per commit), committed_rows, cpu_ns and wal_bytes. A censored result
supplies deadline_ns.
The seal record includes outcome, deadline_ns when censored,
cpu_with_seal_ns for P1, and
for a verified capture, seal_request_ns and report_fsynced_ns on the
same measured clock, seal_clock and report_clock, and report_sha256.
Copy each durable report under artifact_dir/<index>/report.json. Bind the independent
truth.json and transcript.json in oracle.json; incomplete evidence stays pending.
Return oracle_sha256 and report_sha256 per trial, plus the actual measured batch
clock and every report fsync timestamp.
cleanup: stop, reap and remove the owned attempt, or the entire run
when attempt is absent. Return absence_confirmed=true only after checks.
references: provide measured paired samples for previous-build and P32
batch comparisons. See reference_bounds for the fields. Until that
evidence exists, analysis records the measured intervals and stays pending.

Stages retain the raw backend responses. The adapter is site-specific
and must support all five seed modes, workload shape, and safe recovery.

Independent evidence must have content, or the leg stays pending. truth.json
observations are non-empty objects. transcript.json checks are objects with a
name and status (match or mismatch), and its status is mismatch if any check is.
Each raw reference leg names, as endpoint_witness, one of its bound artifacts:
JSON with format tyn-s006-endpoint/1, the reference run_id, attempt, start_ns,
end_ns and state=committed.
"""

import argparse
import contextlib
import json
import os
import random
import signal
import re
import statistics
import subprocess
import sys
import time
import uuid
from pathlib import Path

from accept import SMALL_HOSTS
from accept_baseline import paired_durations, p95_ratio
from accept_s006 import DIGEST, FORMAT, LOSERS, MODES, PROFILE_SEED, RIVALS, artifacts, number, schedule, sha

WORKLOADS = ("P1", "P1-seal", "P1D-1", "P1D-8", *LOSERS)
# P1-long is P1 at 300 s after 60 s, for the check of a ledger that looks cheaper than the log.
P1_STAGES = ("P1", "P1-seal", "P1-long")
# The product reads at most 64 MiB of log evidence, which a timed P1 leg passes: these legs are not sealed.
# CPU per row with the seal comes from P1-seal, the same profile with 100,000 commits.
UNSEALED = ("P1", "P1-long")


def stage_modes(stage):
    """Which modes a pair of this stage holds. Capture off has no seal."""
    return ("off", "log", "key") if stage == "P1-long" else MODES[1:] if stage.startswith("P1D-") else MODES
# Their writes are not timed and the profile gives them no rate.
UNPACED = ("P1D-1", "P1D-8", "hot_key")
# "lost" and "unchecked" are results of a losing case only: see run_trial in s006_backend.
OUTCOMES = ("verified", "wrong", "censored", "lost", "unchecked")
# One trial call holds the longest workload (900 s), the seal and the longest verifier wait.
WORKLOAD_LIMIT_S = 900
VERIFIER_WAIT_LIMIT_S = 900
TRIAL_LIMIT_S = 3600


class Pending(Exception):
    pass


def write(path, value):
    path.write_text(json.dumps(value, separators=(",", ":"), allow_nan=False) + "\n", encoding="utf-8")


def integer(value, minimum):
    if type(value) is not int or not minimum <= value < 2**64:
        raise ValueError("invalid integer measurement")
    return value


def observe(backend, operation, request):
    note = backend(operation, request)
    if note["run_id"] != request["run_id"] or note.get("attempt") != request.get("attempt"):
        raise ValueError("backend response identifies another run or attempt")
    if note.get("status") == "pending":
        raise Pending(f"{operation} evidence is pending")
    if note["status"] != "recorded":
        raise ValueError(f"the {operation} backend result was incomplete")
    return note


def outcome(observation):
    state = observation["outcome"]
    if state not in OUTCOMES:
        raise ValueError("invalid trial outcome")
    return {"outcome": state, **({"deadline_ns": integer(observation["deadline_ns"], 1)}
                                if state == "censored" else {}),
            **({"reason": str(observation["reason"])} if state in ("lost", "unchecked") else {})}


def p1_metrics(request, load, seal):
    if number(load["offered_rate"], 1) != request["offered_rate"]:
        raise ValueError("P1 offered rate differed from calibration")
    times = load["latency_ns"]
    # Only a rehearsal, a first look with shortened legs, takes any count. Nothing in it is judged.
    if len(times) < (1 if request.get("rehearsal") else 100_000):
        raise Pending("P1 needs at least 100000 timed commits")
    ordered = sorted(integer(value, 1) for value in times)
    count = len(ordered)
    rows = integer(load["committed_rows"], 1)
    cpu = integer(load["cpu_ns"], 1)
    total_cpu = cpu if seal is None else integer(seal["cpu_with_seal_ns"], cpu)
    return {"committed": count, "mean_ns": statistics.mean(ordered),
            "median_ns": statistics.median(ordered), "p99_ns": ordered[(99 * count + 99) // 100 - 1],
            "cpu_per_commit": cpu / count, "total_cpu_per_row": total_cpu / rows,
            "wal_bytes_per_row": integer(load["wal_bytes"], 0) / rows}


def seal_time(result, directory, clock, count):
    start = integer(result["seal_request_ns"], 1)
    end = integer(result["report_fsynced_ns"], start + 1)
    if not isinstance(clock, str) or not clock or result["seal_clock"] != clock or result["report_clock"] != clock:
        raise ValueError("seal clocks differ")
    batch = json.loads((directory / "seal-batch.json").read_text())
    if batch != {"clock": clock, "seal_ns": start}:
        raise ValueError("seal request does not match the measured batch clock")
    endpoints = []
    for index in range(count):
        stamp = json.loads((directory / str(index) / "seal-clock.json").read_text())
        if stamp["clock"] != clock or not start <= stamp["seal_ns"] < stamp["fsynced_ns"]:
            raise ValueError("report fsync does not match the measured batch clock")
        endpoints.append(stamp["fsynced_ns"])
    if end != max(endpoints):
        raise ValueError("seal endpoint must be the final report fsync")
    return end - start


def records(value, *fields):
    """True for a non-empty list of objects that each carry the named fields."""
    return isinstance(value, list) and bool(value) and all(
        isinstance(item, dict) and item and all(name in item for name in fields) for item in value)


def verify_capture(report, attempt, mode):
    capture = json.loads(report.read_text())
    if mode == "log":
        complete = (capture.get("format") == "tyn-capture/1" and capture.get("attempt") == attempt
                    and capture.get("script_status") == "completed" and records(capture.get("frames"), "kind")
                    and any(frame["kind"] == "commit" for frame in capture["frames"]))
    else:
        complete = (mode in RIVALS and capture.get("format") == "tyn-rival-facts/1" and capture.get("mode") == mode
                    and capture.get("capture_status") == "complete" and records(capture.get("relations"), "oid", "name"))
    # Every measured workload writes, so no keys means no evidence. Differences may be empty.
    encoded = "key" if mode == "log" else "encoded"
    if (not complete or not records(capture.get("keys"), "key", "first", "last")
            or not records(capture.get("touched"), "relation", encoded)
            or not isinstance(capture.get("differences"), list)):
        raise Pending("complete captured facts are required")


def verify_report(result, directory, request):
    report = directory / "report.json"
    if report.is_symlink() or not report.is_file() or sha(report) != result["report_sha256"]:
        raise ValueError("durable report evidence does not match")
    verify_capture(report, result["attempt"], request["mode"])
    oracle = directory / "oracle.json"
    if oracle.is_symlink() or not oracle.is_file() or sha(oracle) != result.get("oracle_sha256"):
        raise Pending("the captured report has no independent verification")
    verification = json.loads(oracle.read_text())
    binding = {key: request[key] for key in ("run_id", "sha", "host_facts_sha256", "mode")}
    binding.update(attempt=result["attempt"], report_sha256=result["report_sha256"])
    if (verification.get("format") != "tyn-s006-report-verification/1"
            or any(verification.get(name) != value for name, value in binding.items())):
        raise Pending("independent verification does not match this report")
    manifest = verification.get("artifacts")
    if not isinstance(manifest, dict) or set(manifest) != {"truth.json", "transcript.json"}:
        raise Pending("independent truth and verification transcript are required")
    artifacts(directory, manifest)
    truth = json.loads((directory / "truth.json").read_text())
    transcript = json.loads((directory / "transcript.json").read_text())
    checks = transcript.get("checks")
    if (any(evidence.get(name) != value for evidence in (truth, transcript) for name, value in binding.items())
            or truth.get("status") != "complete" or not records(truth.get("observations"))
            or transcript.get("truth_sha256") != manifest["truth.json"]
            or not records(checks, "name", "status")
            or any(not isinstance(check["name"], str) or not check["name"]
                   or check["status"] not in ("match", "mismatch") for check in checks)
            or transcript.get("status") != verification.get("status")
            or transcript.get("status") != ("mismatch" if any(c["status"] == "mismatch" for c in checks) else "match")):
        raise Pending("independent truth and transcript do not verify this report")
    return transcript["status"]


@contextlib.contextmanager
def marks():
    """For the script that copies results: `timed` exists during a leg, and no leg starts while `copying` exists.

    TYN_S006_MARK_DIR names the folder. A copy mark older than the wait is taken as a silent copier.
    """
    name = os.environ.get("TYN_S006_MARK_DIR")
    if not name:
        yield
        return
    folder = Path(name)
    until = time.monotonic() + float(os.environ.get("TYN_S006_COPY_WAIT_S", "600"))
    while (folder / "copying").exists() and time.monotonic() < until:
        time.sleep(1)
    (folder / "timed").touch()
    try:
        yield
    finally:
        (folder / "timed").unlink(missing_ok=True)


def keep(path, value):
    """Write a record whole: a killed run leaves the .part file, never half a record."""
    part = path.with_suffix(".part")
    with part.open("w") as stream:
        json.dump(value, stream)
        stream.flush()
        os.fsync(stream.fileno())
    part.rename(path)


class Broken(RuntimeError):
    """The first pair of a stage cannot be trusted. Nothing about speed is looked at."""


def run_leg(backend, request, pair, mode, directory, seen):
    attempt = uuid.uuid4().hex
    output = directory / attempt
    output.mkdir(mode=0o700)
    context = {**request, "pair": pair, "mode": mode, "attempt": attempt, "artifact_dir": str(output)}
    leg = {"pair": pair, "mode": mode, "attempt": attempt}
    try:
        observed = observe(backend, "trial", context)
        prepared, load = (observed[key] for key in ("prepared", "load"))
        write(output / "prepare.json", prepared)
        clones = prepared["clones"]
        if (len(clones) != request["trials"] or any(not isinstance(x, str) or not x for x in clones)
                or len(set(clones)) != len(clones) or seen.intersection(clones)):
            raise ValueError("fresh trial clones were not confirmed")
        seen.update(clones)
        write(output / "load.json", load)
        leg.update(outcome(load))
        sealed = None
        if leg["outcome"] == "verified" and mode != "off" and request["stage"] not in UNSEALED:
            sealed = observed["seal"]
            write(output / "seal.json", sealed)
            leg.update(outcome(sealed))
            if leg["outcome"] in ("lost", "unchecked") and request["stage"] not in LOSERS:
                raise ValueError("only a losing case can end a seal this way")
            if leg["outcome"] == "unchecked":
                leg["seal_ns"] = integer(sealed["fsynced_ns"], 1) - integer(sealed["seal_request_ns"], 1)
            if leg["outcome"] == "verified":
                reports = sealed["reports"]
                if len(reports) != request["trials"]:
                    raise Pending("a trial report is missing")
                leg["verify_seconds"] = sealed.get("verify_seconds")
                for index, report in enumerate(reports):
                    if (report["run_id"] != request["run_id"]
                            or clones[index].rsplit("/", 1)[-1] != report["attempt"]):
                        raise Pending("a durable report identifies another trial")
                    if verify_report(report, output / str(index), context) != "match":
                        raise ValueError("a verified leg has an independent mismatch")
                    evidence = output / str(index) / "report.json"
                    leg["report_bytes"] = leg.get("report_bytes", 0) + evidence.stat().st_size
                    if mode == "log":
                        leg["report_frames"] = (leg.get("report_frames", 0)
                                                + len(json.loads(evidence.read_text())["frames"]))
        if leg["outcome"] == "verified":
            if request["stage"] in P1_STAGES:
                if sealed is not None:
                    leg["seal_ns"] = seal_time(sealed, output, prepared["clock"], request["trials"])
                leg.update(p1_metrics(request, load, sealed))
            elif sealed is not None and "seal_end" in request:
                leg["seal_ns"] = seal_time(sealed, output, prepared["clock"], request["trials"])
    finally:
        cleaned = observe(backend, "cleanup", context)
        write(output / "cleanup.json", cleaned)
        if cleaned.get("absence_confirmed") is not True:
            raise ValueError("trial teardown was not confirmed")
    return leg


def calibration(backend, request, directory):
    result = observe(backend, "calibration", {**request, "artifact_dir": str(directory)})
    write(directory / "calibration.json", result)
    samples = result["samples"]
    if result.get("complete") is not True or not samples or result.get("absence_confirmed") is not True:
        raise Pending("uncaptured calibration and teardown need complete evidence")
    # By client count, never the highest sample: a stage's connections cannot carry a rate reached with more.
    rates = {integer(row["clients"], 1): integer(row["committed"], 1) * 1_000_000_000 / integer(row["elapsed_ns"], 1)
             for row in samples}
    if not {8, 1} <= rates.keys():
        raise Pending("calibration needs the 8-client and the 1-client sample")
    return {"maximum_commits_per_second": rates[8], "maximum_single_client_commits_per_second": rates[1]}


def workload(backend, request, directory):
    plan = request["schedule"]
    if (not plan or plan != schedule(len(plan), stage_modes(request["stage"])) or request["trials"] != (8 if request["stage"] == "P1D-8" else 1)
            or request["fresh_clones"] is not True or request["reuse_sessions"] is not True):
        raise ValueError("the trial schedule or isolation request differed from the profile")
    if request["stage"] in P1_STAGES:
        number(request["offered_rate"], 1)
    elif request["stage"] in UNPACED:
        request = {key: value for key, value in request.items() if key != "offered_rate"}
    elif request["stage"] == "unrelated_writes" or "offered_rate" not in request:
        pilot = directory.parent / "calibration"
        source = pilot / "request.json"
        receipt = json.loads((pilot / "receipt.json").read_text())
        saved = json.loads(source.read_text())
        if (receipt["status"] != "recorded" or receipt["request_sha256"] != sha(source)
                or any(saved[key] != request[key] for key in ("run_id", "sha", "host"))):
            raise Pending("the paired schedule needs the recorded calibration rate")
        artifacts(pilot, receipt["artifacts"])
        # The unrelated-write target is one connection.
        # Unrelated writes get more headroom: calibration has no side load, and one censored leg voids all of S006.
        sample, share = (("maximum_single_client_commits_per_second", 0.50) if request["stage"] == "unrelated_writes"
                         else ("maximum_commits_per_second", 0.70))
        if sample not in receipt:
            raise Pending("the calibration record lacks the sample this stage needs")
        request = {**request, "offered_rate": share * number(receipt[sample], 1)}
    if request["stage"] in ("P1D-1", "P1D-8") and (
            request["seal_start"], request["seal_end"], request["oracle_verification"]) != (
                "seal_request", "durable_report_fsynced", "outside_timer"):
        raise ValueError("the seal clock does not match the BM-03 contract")
    seen = set()
    paced = request["stage"] in (*P1_STAGES, "unrelated_writes")
    pairs = directory / "pairs"
    pairs.mkdir(exist_ok=True)
    tries = [json.loads(path.read_text()) for path in sorted(pairs.glob("*.json"))]
    done = {record["pair"]: record["legs"] for record in tries if record["accepted"]}
    skipped = {mode: sum(skips(record["legs"], mode) for record in tries) for mode in MODES}
    legs = []
    for pair, order in enumerate(plan, 1):
        while pair not in done:
            measured = []
            for mode in order:
                stop_at = os.environ.get("TYN_S006_STOP_AT")
                if stop_at and time.time() >= float(stop_at):
                    raise Pending("the time limit of this server pair is reached")
                with marks():
                    started = time.monotonic()
                    try:
                        leg = run_leg(backend, request, pair, mode, directory, seen)
                    except (Pending, OSError, ValueError, KeyError, TypeError) as error:
                        if pair == 1:  # a missing file or oracle answer, or a broken sample
                            raise Broken(f"the first pair is broken in {mode}: {error}") from error
                        raise
                    leg["leg_seconds"] = round(time.monotonic() - started, 1)
                # Written last: a folder with leg.json is a finished leg and is not changed again.
                keep(directory / leg["attempt"] / "leg.json", leg)
                measured.append(leg)
            # Founder's rule for a skipped request: the whole pair again, at most twice in a stage. A mode
            # that skipped in two attempts gets no more: that is its own cost.
            now = [mode for mode in MODES if paced and skips(measured, mode)]
            for mode in now:
                skipped[mode] += 1
            again = any(skipped[mode] < 2 for mode in now) and sum(not record["accepted"] for record in tries) < 2
            record = {"pair": pair, "accepted": not again, "modes_that_skipped": now, "legs": measured}
            keep(pairs / f"{len(tries) + 1:04}.json", record)
            tries.append(record)
            if not again:
                done[pair] = measured
        if pair == 1:
            # Never because a capture mode is slow: that is its own result, not a fault of the run.
            broken = sorted({leg["mode"] for leg in done[1]
                             if leg["outcome"] == "wrong"
                             or (leg["mode"] == "off" and leg["outcome"] != "verified"
                                 and request["stage"] in (*P1_STAGES, "P1D-1", "P1D-8"))})
            if broken:
                raise Broken("the first pair is broken in " + ", ".join(broken))
        legs.extend(done[pair])
    used = {leg["attempt"] for record in tries for leg in record["legs"]}
    # An interrupted leg, or one of a pair that was not finished, stays on disk and is named here.
    discarded = sorted(path.name for path in directory.iterdir()
                       if path.is_dir() and path != pairs and path.name not in used)
    return {**({"seal_look": seal_look(done)} if request["stage"] == "P1D-1" else {}),
            "legs": legs, "rerun": [record for record in tries if not record["accepted"]], "discarded": discarded,
            "ruled_out": [mode for mode in MODES if skipped[mode] >= 2]}


def seal_look(done):
    """At a planned look, the rivals whose 0.50x seal ratio is not yet decided: more pairs are due."""
    if len(done) not in (100, 200, 400):
        return None
    rows = [{leg["mode"]: leg for leg in legs} for legs in done.values()]
    undecided = []
    for rival in RIVALS:
        if all(row[mode]["outcome"] == "verified" for row in rows for mode in ("log", rival)):
            low, high = bootstrap([(row["log"]["seal_ns"], row[rival]["seal_ns"]) for row in rows], p95_ratio,
                                  corrected_looks=True)
            if low <= 0.50 < high:
                undecided.append(rival)
    # The fixed limit of 2,000 ms has the same looks.
    for mode in ("log", "key"):
        if all(row[mode]["outcome"] == "verified" for row in rows):
            low, high = seal_bounds([row[mode]["seal_ns"] for row in rows])
            if low <= 2_000_000_000 < high:
                undecided.append(f"{mode} seal p95")
    return {"pairs": len(rows), "undecided": undecided, "next": {100: 200, 200: 400}.get(len(rows)) if undecided else None}


def skips(legs, mode):
    """Whether the leg of this mode was censored for a skipped request, not for running out of time."""
    return any(leg["mode"] == mode and leg["outcome"] == "censored" and leg["deadline_ns"] < WORKLOAD_LIMIT_S * 10**9
               for leg in legs)


def run_backend(executable, operation, request):
    timeout = 300 if operation == "cleanup" else 2400 if operation == "calibration" else TRIAL_LIMIT_S
    process = subprocess.Popen([executable, operation], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE, text=True, start_new_session=True)

    def interrupted(*_):
        raise SystemExit("measured stage interrupted")

    previous = signal.signal(signal.SIGTERM, interrupted)
    try:
        stdout, stderr = process.communicate(json.dumps(request), timeout=timeout)
    except BaseException:
        # The backend owns its local SSH tunnels and load children. Do not let any survive a timeout.
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        process.wait()
        raise
    finally:
        signal.signal(signal.SIGTERM, previous)
    sys.stderr.write(stderr)  # this process's output is the stage's private.log
    if process.returncode != 0:
        raise ValueError(f"the {operation} backend command exited {process.returncode}")
    return json.loads(stdout)


def bootstrap(rows, estimate, corrected_looks=False):
    rng = random.Random(PROFILE_SEED)
    estimates = [estimate(rng.choices(rows, k=len(rows))) for _ in range(10_000)]
    if corrected_looks:
        estimates.sort()
        return [estimates[83], estimates[9916]]
    center = estimate(rows)
    margin = 2.54 * statistics.stdev(estimates)
    return [center - margin, center + margin]


def ratio_of_means(rows):
    return statistics.mean(a for a, _ in rows) / statistics.mean(b for _, b in rows)


def load_ratio(rows):
    low, high = bootstrap(rows, ratio_of_means)
    return [max(0, low), high]


def worst(bounds):
    return [max(values) for values in zip(*bounds, strict=True)]


def seal_bounds(rows):
    count = len(rows)
    low, high = {100: (11, 2), 200: (18, 4), 400: (30, 11)}[count]
    ordered = sorted(rows)
    return [ordered[-low], ordered[-high]]


def stage_rows(request, root):
    inputs = request["inputs"]
    if set(inputs) != {"calibration", *WORKLOADS}:
        raise ValueError("analysis needs all scheduled stage receipts")
    result = {}
    for stage, digest in inputs.items():
        folder = root / stage
        path = folder / "receipt.json"
        stage_request = folder / "request.json"
        if path.is_symlink() or stage_request.is_symlink() or sha(path) != digest:
            raise ValueError("stage evidence changed")
        receipt = json.loads(path.read_text())
        source = json.loads(stage_request.read_text())
        if (receipt["request_sha256"] != sha(stage_request) or receipt["status"] != "recorded"
                or receipt["cleanup"] != "complete"
                or source["stage"] != stage
                or source["run_id"] != request.get("sources", {}).get(stage, request["run_id"])
                or any(source[key] != request[key] for key in ("sha", "host"))):
            raise ValueError("analysis stage belongs to another request")
        artifacts(folder, receipt["artifacts"])
        if stage != "calibration":
            rows = []
            for index, order in enumerate(source["schedule"], 1):
                chunk = receipt["legs"][(index - 1) * len(order):index * len(order)]
                if [(leg["pair"], leg["mode"]) for leg in chunk] != [(index, mode) for mode in order]:
                    raise ValueError("stored pair order differs")
                rows.append({leg["mode"]: leg for leg in chunk})
            if len(receipt["legs"]) != sum(map(len, source["schedule"])):
                raise ValueError("unexpected timing legs")
            result[stage] = rows
    return result


def values(rows, mode, name):
    return [integer(row[mode][name], 1) for row in rows]


def measured_bounds(rows):
    p1, short = rows["P1"], rows["P1-seal"]  # short: the sealed legs of the same profile
    # One branch decides the 2,000 ms limit and the 0.50x ratio. Eight branches are only reported.
    p1d, eight = [rows["P1D-1"]], rows["P1D-8"]
    if (len(p1) != 30 or len(short) != 30 or len(p1d[0]) not in (100, 200, 400) or len(eight) != 20
            or any(row["off"]["outcome"] != "verified" for row in (*p1, *short))):
        raise Pending("complete verified P1 and P1D pairs are required for analysis")
    unavailable = {mode for block in (p1, short, *p1d) for row in block for mode, leg in row.items()
                   if leg["outcome"] != "verified"}
    methods = {}
    for mode in ("log", "key"):
        if any(row[mode]["outcome"] != "verified" for row in (*p1, *short)):
            methods[mode] = {}  # ruled out: decide() reads no figure of it
            continue
        methods[mode] = {
            result: load_ratio([(row[mode][metric], row["off"][metric]) for row in p1])
            for result, metric in (("mean_off", "mean_ns"), ("p99_off", "p99_ns"), ("cpu_off", "cpu_per_commit"))
        }
        if mode not in unavailable:
            methods[mode]["seal_p95_ns"] = worst([seal_bounds(values(block, mode, "seal_ns")) for block in p1d])
    effects = {}
    for rival in RIVALS:
        if {"log", rival} & unavailable:
            effects[rival] = {}
            continue
        jobs = []
        for row, sealed in zip(p1, short, strict=True):
            off = row["off"]["median_ns"]
            ledger = row[rival]["median_ns"] - off
            log = row["log"]["median_ns"] - off
            jobs.append((ledger / off, log - 0.50 * ledger,
                         sealed["log"]["total_cpu_per_row"] - sealed[rival]["total_cpu_per_row"]))
        effects[rival] = {name: bootstrap(list(column), statistics.mean)
                          for name, column in zip(("ledger_increase", "median_contrast_ns",
                                                   "cpu_contrast_ns_per_row"), zip(*jobs), strict=True)}
        effects[rival]["seal_ratio"] = worst([
            bootstrap(list(zip(values(block, "log", "seal_ns"), values(block, rival, "seal_ns"), strict=True)),
                      p95_ratio, corrected_looks=True) for block in p1d
        ])
    reported = {}
    for mode in MODES[1:]:
        if any(row[mode]["outcome"] == "wrong" for row in eight):  # accept_s006 fails the run for it
            reported[mode] = {"outcome": "wrong"}
            continue
        done = [row for row in eight if row[mode]["outcome"] == "verified"]
        reported[mode] = {"censored": len(eight) - len(done)}
        if done:
            seals = values(done, mode, "seal_ns")
            reported[mode].update(median_ns=statistics.median(seals),
                                  interval_ns=bootstrap(seals, statistics.median))
    return {"methods": methods, "effects": effects, "eight_branches": reported}


def reference_ratio(pairs, count, tail=False):
    timings = paired_durations(pairs, count)
    if tail:
        return bootstrap(timings, p95_ratio, corrected_looks=True)
    rows = []
    for legs in pairs:
        pair = {leg["side"]: number(leg["value"], 0) for leg in legs}
        if min(pair.values()) <= 0:
            raise ValueError("reference ratios need positive values")
        rows.append((pair["candidate"], pair["baseline"]))
    return load_ratio(rows)


def reference_evidence(pairs, reference, directory, mode, metric, baseline, profile):
    """Bind each measured pair leg to its own sealed raw timing/metric record."""
    manifest = reference["artifacts"]
    seen = set()
    for pair in pairs:
        for leg in pair:
            name = leg["artifact"]
            if name in seen or name not in manifest:
                raise Pending("a unique raw reference leg is required")
            seen.add(name)
            raw = json.loads((directory / name).read_text())
            build = reference["builds"]["candidate" if leg["side"] == "candidate" else baseline]
            expected = {"run_id": reference["reference_run_id"], "host": reference["host"],
                        "host_facts_sha256": reference["host_facts_sha256"], "fixture": reference["fixture"],
                        "build": build, "mode": "key" if baseline == "candidate" and leg["side"] == "baseline" else mode,
                        "metric": metric, "profile": profile}
            expected.update({key: leg[key] for key in ("side", "attempt", "status", "start_ns", "end_ns")})
            if any(raw.get(key) != value for key, value in expected.items()):
                raise Pending("raw reference leg does not identify this comparison")
            evidence = raw.get("artifacts")
            if not isinstance(evidence, dict) or not evidence or any(
                    artifact == name or manifest.get(artifact) != digest for artifact, digest in evidence.items()):
                raise Pending("raw reference leg lacks bound observations")
            witness = raw.get("endpoint_witness")
            if witness not in evidence:
                raise Pending("raw reference leg lacks a committed endpoint witness")
            try:
                endpoint = json.loads((directory / witness).read_text())
            except ValueError:
                endpoint = None
            committed = {"format": "tyn-s006-endpoint/1", "run_id": reference["reference_run_id"],
                         "state": "committed", **{key: leg[key] for key in ("attempt", "start_ns", "end_ns")}}
            if not isinstance(endpoint, dict) or any(endpoint.get(key) != value for key, value in committed.items()):
                raise Pending("the endpoint witness does not record this committed leg")
            if metric in ("p99_previous", "mean_previous", "cpu_previous"):
                observed = p1_metrics({"offered_rate": raw["load"]["offered_rate"]}, raw["load"], raw.get("seal"))
                field = {"p99_previous": "p99_ns", "mean_previous": "mean_ns",
                         "cpu_previous": "cpu_per_commit"}[metric]
                if observed[field] != leg["value"]:
                    raise Pending("reference value differs from raw measurement")


def reference_bounds(reference, request, rows, measured, directory):
    """Consume sealed same-host reference runs, including raw per-leg evidence."""
    if (reference.get("complete") is not True or reference.get("batch_profile") != "P32"
            or any(reference[key] != request[key]
                   for key in ("sha", "host", "host_facts_sha256", "fixture_seed", "measured_versions"))
            or not re.fullmatch(r"[0-9a-f]{32}", reference.get("reference_run_id", ""))
            or reference["reference_run_id"] == request["run_id"]):
        raise Pending("same-host prior-build and P32 reference pairs are required")
    calibration = directory.parent / "calibration"
    build = json.loads((calibration / "build.json").read_text())["release"]
    if (reference.get("fixture") != json.loads((calibration / "fixture.json").read_text())
            or reference.get("builds", {}).get("candidate") != {key: build[key] for key in ("sha", "binary_sha256")}):
        raise Pending("reference candidate build or fixture differs from calibration")
    for field in ("previous", "release"):
        accepted = reference["builds"][field]
        if (not re.fullmatch(r"[0-9a-f]{40}", accepted["sha"])
                or not DIGEST.fullmatch(accepted["binary_sha256"]) or accepted["sha"] == request["sha"]):
            raise Pending("reference build identity is missing")
    raw = directory / "reference-raw"
    artifacts(raw, reference["artifacts"])
    results = {}
    for mode in ("log", "key"):
        method = reference["methods"][mode]
        results[mode] = {}
        for name in ("p99_previous", "mean_previous", "cpu_previous"):
            reference_evidence(method[name], reference, raw, mode, name, "previous", "P1")
            results[mode][name] = reference_ratio(method[name], 30)
        if "seal_p95_ns" in measured[mode]:
            intervals = []
            for trials in ("1", "8"):
                pairs = method["seal_previous"][trials]
                reference_evidence(pairs, reference, raw, mode, "seal_previous", "previous", f"P1D-{trials}")
                intervals.append(reference_ratio(pairs, len(rows[f"P1D-{trials}"]), tail=True))
            results[mode]["seal_previous"] = worst(intervals)
        for name, baseline in (("batch_r2", "candidate"), ("batch_previous", "previous"), ("batch_release", "release")):
            count = len(method[name])
            if count not in (100, 200, 400):
                raise Pending("P32 comparisons need at least 100 measured pairs")
            reference_evidence(method[name], reference, raw, mode, name, baseline, "P32")
            results[mode][name] = reference_ratio(method[name], count, tail=True)
    return results


def analyze(backend, request, directory):
    if request["bootstrap_resamples"] != 10_000 or request["trial_concurrency"] != [1, 8]:
        raise ValueError("analysis request changed the comparison protocol")
    rows = stage_rows(request, directory.parent)
    bounds = measured_bounds(rows)
    write(directory / "measured-bounds.json", bounds)
    # No previous build at the first S006, and BM-01.b is in S018: see NOT_JUDGED in accept_s006.
    return {"bounds": bounds}


def outputs(directory):
    excluded = {"request.json", "receipt.json", "private.log"}
    paths = [path for path in directory.rglob("*") if path.is_file()
             and not (path.parent == directory and path.name in excluded)]
    manifest = {path.relative_to(directory).as_posix(): sha(path) for path in paths if not path.is_symlink()}
    if any(path.is_symlink() for path in paths):
        raise ValueError("symbolic link in backend evidence")
    artifacts(directory, manifest)
    return manifest


def run_stage(request, directory, executable):
    stage = request["stage"]
    if (request["format"] != FORMAT or stage != directory.name
            or not re.fullmatch(r"[0-9a-f]{32}", request["run_id"])
            or not re.fullmatch(r"[0-9a-f]{40}", request["sha"])
            or request["host"] not in ("H1", *SMALL_HOSTS)):
        raise ValueError("invalid S006 driver request")
    state = directory.parent / "driver-state.json"
    if state.is_symlink():
        raise ValueError("invalid driver state")
    if stage == "cleanup" and not state.exists():
        return {"cleanup": "complete"}
    if stage == "analysis":  # arithmetic on the recorded legs: no backend, so --join runs on any host
        return {**analyze(None, request, directory), "cleanup": "complete", "artifacts": outputs(directory)}
    if not executable:
        raise Pending("TYN_S006_BACKEND is required for measured stages")
    backend = Path(executable)
    if not backend.is_absolute() or not backend.is_file() or not os.access(backend, os.X_OK):
        raise ValueError("TYN_S006_BACKEND must name an absolute executable path")
    backend = backend.resolve(strict=True)
    recorded = {key: request[key] for key in ("run_id", "sha", "host", "host_facts_sha256", "target")}
    recorded["backend_sha256"] = sha(backend)
    if not state.exists():
        with state.open("x") as stream:
            json.dump(recorded, stream)
            stream.flush()
            os.fsync(stream.fileno())
    elif json.loads(state.read_text()) != recorded:
        raise ValueError("driver backend or run changed across stages")

    def call(operation, context):
        return run_backend(backend, operation, context)

    if stage == "cleanup":
        confirmed = observe(call, "cleanup", {**request, "artifact_dir": str(directory)})
        write(directory / "cleanup.json", confirmed)
        if confirmed.get("absence_confirmed") is not True:
            raise ValueError("run teardown was not confirmed")
        return {"cleanup": "complete"}
    if stage == "calibration":
        result = calibration(call, request, directory)
    elif stage == "analysis":
        result = analyze(call, request, directory)
    elif stage in (*WORKLOADS, "P1-long"):
        result = workload(call, request, directory)
    else:
        raise ValueError("unknown S006 stage")
    if sha(backend) != recorded["backend_sha256"]:
        raise ValueError("driver backend changed during the stage")
    return {**result, "cleanup": "complete", "artifacts": outputs(directory)}


def main(args):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--request", type=Path, required=True)
    parser.add_argument("--receipt", type=Path, required=True)
    options = parser.parse_args(args)
    if options.request.is_symlink() or options.receipt.is_symlink():
        parser.error("request and receipt must be ordinary files")
    path = options.request.resolve(strict=True)
    receipt_path = options.receipt.resolve()
    if path.name != "request.json" or receipt_path != path.with_name("receipt.json"):
        parser.error("request.json and receipt.json must share the stage directory")
    request = json.loads(path.read_text())
    receipt = {"format": FORMAT, "request_sha256": sha(path)}
    try:
        receipt.update(run_stage(request, path.parent, os.environ.get("TYN_S006_BACKEND")), status="recorded")
    except Broken as error:
        receipt.update(status="unfinished", reason=str(error), broken=True)
    except Pending as error:
        receipt.update(status="pending", reason=str(error))
    except ValueError as error:
        receipt.update(status="unfinished", reason=str(error))
    except (OSError, TypeError, KeyError, ArithmeticError, subprocess.SubprocessError) as error:
        receipt.update(status="unfinished", reason=f"measured stage incomplete ({type(error).__name__})")
    write(receipt_path, receipt)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
