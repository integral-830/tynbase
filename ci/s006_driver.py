#!/usr/bin/env python3
"""Run the measured S006 stages for ci/accept_s006.py.

TYN_S006_BACKEND names an absolute executable on the load host. It takes
one operation argument and a JSON request on stdin, and emits one JSON
response on stdout. It owns the measured-host inventory for each run_id
and must record ownership before creating a resource. Every response
echoes run_id and, for a leg, attempt. Use status=recorded on success,
or status=pending when the necessary evidence is unavailable. Operations are:

calibration: sweep capture off to saturation and return complete=true
and samples of committed and elapsed_ns.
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
Copy the exact durable report to artifact_dir/report.json and a separate
verification receipt to oracle.json (run_id, attempt, report_sha256 and
status=match). Return oracle_sha256 to bind the receipt to the report.
cleanup: stop, reap and remove the owned attempt, or the entire run
when attempt is absent. Return absence_confirmed=true only after checks.
references: provide measured paired samples for previous-build and P32
batch comparisons. See reference_bounds for the fields. Until that
evidence exists, analysis records the measured intervals and stays pending.

Stages retain the raw backend responses. The adapter is site-specific
and must support all five seed modes, workload shape, and safe recovery.
"""

import argparse
import json
import os
import random
import re
import statistics
import subprocess
import sys
import uuid
from pathlib import Path

from accept_baseline import paired_durations, p95_ratio
from accept_s006 import DIGEST, FORMAT, LOSERS, MODES, PROFILE_SEED, RIVALS, artifacts, number, schedule, sha

WORKLOADS = ("P1", "P1D-1", "P1D-8", *LOSERS)
OUTCOMES = ("verified", "wrong", "censored")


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
                                if state == "censored" else {})}


def p1_metrics(request, load, seal):
    if number(load["offered_rate"], 1) != request["offered_rate"]:
        raise ValueError("P1 offered rate differed from calibration")
    times = load["latency_ns"]
    if len(times) < 100_000:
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


def seal_time(result, directory, clock):
    start = integer(result["seal_request_ns"], 0)
    end = integer(result["report_fsynced_ns"], start + 1)
    if not isinstance(clock, str) or not clock or result["seal_clock"] != clock or result["report_clock"] != clock:
        raise ValueError("seal clocks differ")
    return end - start


def verify_report(result, directory):
    report = directory / "report.json"
    if report.is_symlink() or not report.is_file() or sha(report) != result["report_sha256"]:
        raise ValueError("durable report evidence does not match")
    oracle = directory / "oracle.json"
    if oracle.is_symlink() or not oracle.is_file() or sha(oracle) != result.get("oracle_sha256"):
        raise Pending("the captured report has no independent verification")
    verification = json.loads(oracle.read_text())
    if (verification["status"] != "match"
            or any(verification[name] != result[name] for name in ("run_id", "attempt", "report_sha256"))):
        raise Pending("independent verification does not match this report")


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
        if leg["outcome"] == "verified" and mode != "off":
            sealed = observed["seal"]
            write(output / "seal.json", sealed)
            leg.update(outcome(sealed))
            if leg["outcome"] == "verified":
                if "reports" in sealed:
                    reports = sealed["reports"]
                    if len(reports) != request["trials"]:
                        raise Pending("a trial report is missing")
                    for index, report in enumerate(reports):
                        if (report["run_id"] != request["run_id"]
                                or clones[index].rsplit("/", 1)[-1] != report["attempt"]):
                            raise Pending("a durable report identifies another trial")
                        verify_report(report, output / str(index))
                else:
                    verify_report(sealed, output)
        if leg["outcome"] == "verified":
            if request["stage"] == "P1":
                leg.update(p1_metrics(request, load, sealed))
            elif sealed is not None and "seal_end" in request:
                leg["seal_ns"] = seal_time(sealed, output, prepared["clock"])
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
    rate = max(integer(row["committed"], 1) * 1_000_000_000 / integer(row["elapsed_ns"], 1)
               for row in samples)
    return {"maximum_commits_per_second": rate}


def workload(backend, request, directory):
    plan = request["schedule"]
    if (not plan or plan != schedule(len(plan)) or request["trials"] != (8 if request["stage"] == "P1D-8" else 1)
            or request["fresh_clones"] is not True or request["reuse_sessions"] is not True):
        raise ValueError("the trial schedule or isolation request differed from the profile")
    if request["stage"] == "P1":
        number(request["offered_rate"], 1)
    elif "offered_rate" not in request:
        pilot = directory.parent / "calibration"
        source = pilot / "request.json"
        receipt = json.loads((pilot / "receipt.json").read_text())
        saved = json.loads(source.read_text())
        if (receipt["status"] != "recorded" or receipt["request_sha256"] != sha(source)
                or any(saved[key] != request[key] for key in ("run_id", "sha", "host"))):
            raise Pending("the paired schedule needs the recorded calibration rate")
        artifacts(pilot, receipt["artifacts"])
        request = {**request, "offered_rate": 0.70 * number(receipt["maximum_commits_per_second"], 1)}
    if request["stage"] in ("P1D-1", "P1D-8") and (
            request["seal_start"], request["seal_end"], request["oracle_verification"]) != (
                "seal_request", "durable_report_fsynced", "outside_timer"):
        raise ValueError("the seal clock does not match the BM-03 contract")
    seen = set()
    return {"legs": [run_leg(backend, request, pair, mode, directory, seen)
                     for pair, order in enumerate(plan, 1) for mode in order]}


def run_backend(executable, operation, request):
    done = subprocess.run([executable, operation], input=json.dumps(request), capture_output=True,
                          text=True, timeout=110 if operation == "cleanup" else 1200)
    if done.returncode != 0:
        raise ValueError(f"the {operation} backend command exited {done.returncode}")
    return json.loads(done.stdout)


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
                or any(source[key] != request[key] for key in ("run_id", "sha", "host"))):
            raise ValueError("analysis stage belongs to another request")
        artifacts(folder, receipt["artifacts"])
        if stage != "calibration":
            rows = []
            for index, order in enumerate(source["schedule"], 1):
                chunk = receipt["legs"][(index - 1) * len(MODES):index * len(MODES)]
                if [(leg["pair"], leg["mode"]) for leg in chunk] != [(index, mode) for mode in order]:
                    raise ValueError("stored pair order differs")
                rows.append({leg["mode"]: leg for leg in chunk})
            if len(receipt["legs"]) != len(rows) * len(MODES):
                raise ValueError("unexpected timing legs")
            result[stage] = rows
    return result


def values(rows, mode, name):
    return [integer(row[mode][name], 1) for row in rows]


def measured_bounds(rows):
    p1 = rows["P1"]
    p1d = [rows[name] for name in ("P1D-1", "P1D-8")]
    if (len(p1) != 30 or any(len(block) not in (100, 200, 400) for block in p1d)
            or any(row[mode]["outcome"] != "verified" for row in p1 for mode in ("off", "log", "key"))
            or any(row["off"]["outcome"] != "verified" for block in p1d for row in block)):
        raise Pending("complete verified P1 and P1D pairs are required for analysis")
    unavailable = {mode for block in (p1, *p1d) for row in block for mode in MODES
                   if row[mode]["outcome"] != "verified"}
    methods = {}
    for mode in ("log", "key"):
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
        for row in p1:
            off = row["off"]["median_ns"]
            ledger = row[rival]["median_ns"] - off
            log = row["log"]["median_ns"] - off
            jobs.append((ledger / off, log - 0.50 * ledger,
                         row["log"]["total_cpu_per_row"] - row[rival]["total_cpu_per_row"]))
        effects[rival] = {name: bootstrap(list(column), statistics.mean)
                          for name, column in zip(("ledger_increase", "median_contrast_ns",
                                                   "cpu_contrast_ns_per_row"), zip(*jobs), strict=True)}
        effects[rival]["seal_ratio"] = worst([
            bootstrap(list(zip(values(block, "log", "seal_ns"), values(block, rival, "seal_ns"), strict=True)),
                      p95_ratio, corrected_looks=True) for block in p1d
        ])
    return {"methods": methods, "effects": effects}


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


def reference_bounds(reference, request, rows, measured):
    """Require same-run reference evidence with explicit P32 and prior build identities.

    references.methods.{log,key} holds three 30-pair p99_previous,
    mean_previous and cpu_previous arrays, seal_previous keyed by
    concurrency "1"/"8", and three P32 pair arrays batch_r2,
    batch_previous and batch_release. Each pair is an ordered pair of
    candidate and baseline legs with attempt, start_ns, end_ns and status.
    P1 legs also supply the metric's value in its natural units.
    """
    if (reference.get("complete") is not True or reference["batch_profile"] != "P32"
            or any(reference[key] != request[key]
                   for key in ("sha", "host", "host_facts_sha256", "fixture_seed", "measured_versions"))
            or any(not re.fullmatch(r"[0-9a-f]{40}", reference[key]) or reference[key] == request["sha"]
                   for key in ("previous_sha", "release_sha"))):
        raise Pending("same-host prior-build and P32 reference pairs are required")
    results = {}
    for mode in ("log", "key"):
        method = reference["methods"][mode]
        results[mode] = {name: reference_ratio(method[name], 30)
                         for name in ("p99_previous", "mean_previous", "cpu_previous")}
        if "seal_p95_ns" in measured[mode]:
            results[mode]["seal_previous"] = worst([
                reference_ratio(method["seal_previous"][trials], len(rows[f"P1D-{trials}"]), tail=True)
                for trials in ("1", "8")
            ])
        for name in ("batch_r2", "batch_previous", "batch_release"):
            count = len(method[name])
            if count not in (100, 200, 400):
                raise Pending("P32 comparisons need at least 100 measured pairs")
            results[mode][name] = reference_ratio(method[name], count, tail=True)
    return results


def analyze(backend, request, directory):
    if request["bootstrap_resamples"] != 10_000 or request["trial_concurrency"] != [1, 8]:
        raise ValueError("analysis request changed the comparison protocol")
    rows = stage_rows(request, directory.parent)
    bounds = measured_bounds(rows)
    write(directory / "measured-bounds.json", bounds)
    references = observe(backend, "references", {**request, "artifact_dir": str(directory)})
    write(directory / "references.json", references)
    reference = reference_bounds(references, request, rows, bounds["methods"])
    for mode, measured in bounds["methods"].items():
        measured.update(reference[mode])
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
            or request["host"] not in ("H1", "H1-S")):
        raise ValueError("invalid S006 driver request")
    state = directory.parent / "driver-state.json"
    if state.is_symlink():
        raise ValueError("invalid driver state")
    if stage == "cleanup" and not state.exists():
        return {"cleanup": "complete"}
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
    elif stage in WORKLOADS:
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
