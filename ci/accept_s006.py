#!/usr/bin/env python3
"""Coordinate S006 on a supplied H1-S, H1-8 or H1 pair.

The load-host driver is invoked as PATH --request request.json --receipt receipt.json.
It must provision fresh isolated trials, exercise the supplied schedule, and close
its resources. Each receipt echoes the request SHA-256 and reports status, cleanup,
and SHA-256 of raw files relative to the request directory. A recorded workload
receipt includes ordered legs with pair, mode, attempt and outcome. P1 reports
committed counts and censored legs include their deadlines. A verified P1D
capture leg reports seal_ns from seal request to report fsync on the same
monotonic clock. Oracle verification determines the outcome after the timer
ends. The analysis request binds its confidence bounds to the recorded receipts.

--pair a|b|c runs calibration and the stages of one host pair: a P1; b P1D-1; c the losing
cases, then P1D-8. It runs no analysis and always ends inconclusive. --resume
RUN_ID continues a stopped one: recorded stages and pairs that finished are kept, and
a larger --seal-pairs extends them. With any size below the plan's it is a rehearsal,
never judged, and only then may a P1 leg have under 100,000 commits. --join A B C
copies the three folders into one, refuses any difference between them and judges it,
with --host-facts naming the facts of the pair that ran correctness.
Pair a runs P1 (timed, not sealed) and P1-seal (100,000 commits, sealed). Pair c first times BM-04.a; --join judges it and BM-02.a. Correctness may come from a rehearsal
host; it times nothing. --join compares kernel, ZFS and PostgreSQL lines of its facts with the pairs'.
TYN_S006_STOP_AT, in unix seconds, starts no leg after that time. Exit status 5 means
the first pair of a stage was broken.
"""

import argparse
import hashlib
import json
import math
import os
import platform
import random
import re
import shutil
import signal
import subprocess
import sys
import tomllib
import uuid
from pathlib import Path
from types import SimpleNamespace

from accept import EXIT, REDUCED_MARK, REHEARSAL_MARK, ROOT, SMALL_HOSTS, Stop
from accept_s002 import clean_head, measured_versions, stop_group
from accept_s003 import Remote, checked, write
from accept_s003 import LIMIT_NS as START_LIMIT_NS, STARTS, ranks, run_once
from host_setup import CPU_LATENCY_CHECK, cpu_latency_is_zero

MODES = ("off", "log", "key", "append", "summary")
RIVALS = MODES[2:]
PROFILE_SEED = 20260926
LOAD_PAIRS = 30
LOSERS = {"wide_rows": {"rows": 1_000_000, "row_width_bytes": 2048},
          "hot_key": {"touched_keys": 1, "writes": 100_000},
          "unrelated_writes": {"same_unrelated_rate": True}}
CHECKS = ("G09", "G10", "N17", "N21", "N22", "N23", "ledger_protections", "commit_before_result",
          "R4", "R6", "prior_gates", "undo")
# Founder's decision: these two may be left out, and the report says so. They never count as a match.
MAY_NOT_RUN = ("G09", "R6")
FORMAT = "tyn-s006-measurement/1"
REPORT_BINDING = "tyn-s006-report-binding/1"
DIGEST = re.compile(r"[0-9a-f]{64}")


def sha(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def number(value, minimum=None):
    if (type(value) not in (int, float) or abs(value) > sys.float_info.max or not math.isfinite(value)
            or (minimum is not None and value < minimum)):
        raise ValueError("invalid measurement")
    return value


def bounds(value, minimum=None):
    low, high = value
    if number(low, minimum) > number(high, minimum):
        raise ValueError("reversed confidence interval")
    return low, high


def schedule(pairs, modes=MODES):
    """Every matched block includes all of the modes. Adjacent blocks reverse their order."""
    rng = random.Random(PROFILE_SEED)
    order = list(modes)
    rows = []
    for pair in range(1, pairs + 1):
        if pair % 2:
            rng.shuffle(order)
        else:
            order.reverse()
        rows.append(list(order))
    return rows


# Founder's decision for the first S006, 30 December 2026: 120 s measured after 30 s warm-up, not 300 after 60.
P1_SECONDS, P1_WARMUP = 120, 30


EIGHT_PAIRS = 20


LONG_PAIRS, LONG_SECONDS, LONG_WARMUP = 5, 300, 60
ROWS = (("median commit time", "median_ns"), ("CPU per committed row, seal included", "total_cpu_per_row"))


def long_spec(p1):
    """Founder's check of a short leg: the same pair of hosts, P1 again for off, log and key, at full length."""
    return {**p1, "duration_seconds": LONG_SECONDS, "warmup_seconds": LONG_WARMUP,
            "schedule": schedule(LONG_PAIRS, ("off", "log", "key"))}


def dearer_log(legs, cpu_legs=None):
    """The rows in which the log costs more than the key ledger: the mean over the pairs that have both.

    CPU with the seal comes from cpu_legs, the sealed short legs (P1-seal). The long legs are not sealed, so
    their check compares CPU without it."""
    found = []
    for (row, field), source in zip(ROWS, (legs, cpu_legs or legs)):
        pairs = {}
        for leg in source:
            if leg["mode"] in ("log", "key") and leg["outcome"] == "verified":
                pairs.setdefault(leg["pair"], {})[leg["mode"]] = leg
        both = [pair for pair in pairs.values() if len(pair) == 2]
        if both and sum(pair["log"][field] - pair["key"][field] for pair in both) > 0:
            found.append(row)
    return found


def workload_stages(rate, seal_pairs):
    yield "P1", {"profile": "P1", "trials": 1, "touched_keys": 100, "clients_per_trial": 32,
                 "duration_seconds": P1_SECONDS, "warmup_seconds": P1_WARMUP, "checkpoint_at_share": 0.5,
                 "offered_rate": rate, "schedule": schedule(LOAD_PAIRS)}
    # The same profile with a fixed count, sealed: 100,000 commits stay under the log reader's limit.
    yield "P1-seal", {"profile": "P1", "trials": 1, "touched_keys": 100, "clients_per_trial": 32,
                      "transactions_per_client": 3125, "offered_rate": rate, "schedule": schedule(LOAD_PAIRS)}
    for trials in (1, 8):
        yield f"P1D-{trials}", {"profile": "P1D", "trials": trials, "touched_keys": 10_000,
                                "seal_start": "seal_request", "seal_end": "durable_report_fsynced",
                                "seal_form": "local", "oracle_verification": "outside_timer",
                                "batch_start": "submission",
                                # Founder's decision: no capture-off legs (off has no seal), and eight branches
                                # are 20 pairs that are only reported. Looks apply to one branch.
                                "schedule": schedule(seal_pairs if trials == 1 else EIGHT_PAIRS, MODES[1:])}
    for name, workload in LOSERS.items():
        yield name, {"profile": "P1D", "trials": 1, "schedule": schedule(2), **workload}


def run_driver(driver, request, receipt, seconds, directory):
    with (directory / "private.log").open("ab") as log:
        process = subprocess.Popen([driver, "--request", request, "--receipt", receipt], cwd=ROOT,
                                   stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
                                   start_new_session=True)
        try:
            return process.wait(timeout=seconds)
        finally:
            stop_group(process)


def artifacts(directory, manifest):
    if not isinstance(manifest, dict) or not manifest:
        raise ValueError("missing raw artifacts")
    directory = directory.resolve()
    for name, digest in manifest.items():
        relative = Path(name)
        path = directory / relative
        if (relative.is_absolute() or not relative.parts or any(
                part == ".." or not re.fullmatch(r"[a-zA-Z0-9_.-]+", part) for part in relative.parts)
                or path.resolve() != path
                or not path.is_file() or not DIGEST.fullmatch(digest) or sha(path) != digest):
            raise ValueError("raw artifact is unavailable or its digest differs")


def manifest(directory):
    # Raw trial files can exceed memory. Only hash ordinary files inside this run.
    files = []
    for path in sorted(directory.rglob("*")):
        relative = path.relative_to(directory)
        if relative == Path("SHA256SUMS") and not path.is_symlink():
            continue
        if path.is_symlink() or any(not re.fullmatch(r"[a-zA-Z0-9_.-]+", part) for part in relative.parts):
            raise ValueError("unexpected path in measurement evidence")
        if path.is_file():
            files.append(f"{sha(path)}  {relative.as_posix()}\n")
    return "".join(files)


def seal(directory):
    (directory / "SHA256SUMS").write_text(manifest(directory), encoding="utf-8")


PG_VERSION_COMMAND = "/usr/lib/postgresql/18/bin/postgres --version"
# The founder's host pairs for the first S006. Each runs its own calibration.
PAIRS = {"a": ("P1", "P1-seal"), "b": ("P1D-1",), "c": (*LOSERS, "P1D-8")}
# What two pairs' requests may differ in. The offered rate is checked against that pair's own calibration.
PAIR_OWN = {"run_id", "host_facts_sha256", "target", "host_pair", "offered_rate"}
SAME_FOR_ALL = ("step", "sha", "host", "fixture_seed", "measured_versions", "driver_sha256", "rehearsal")

# The exit status of a run that stopped because the first pair of a stage was broken.
BROKEN, BROKEN_EXIT = "broken first pair", 5


def set_aside(path):
    """Keep an earlier attempt's file under a new name. Nothing is overwritten."""
    number_ = 1
    while (kept := path.with_name(f"{path.stem}-{number_}{path.suffix}")).exists():
        number_ += 1
    path.rename(kept)


def stage(driver, root, common, name, spec, timeout, report, run=run_driver, resume=False, recorded=False):
    directory = root / name
    directory.mkdir(mode=0o700, exist_ok=resume or recorded)
    request = directory / "request.json"
    receipt = directory / "receipt.json"
    wanted = json.loads(json.dumps({"format": FORMAT, **common, "stage": name, **spec}))
    if recorded:  # joined from another pair's folder: read and checked, never run
        had = json.loads(request.read_text())
        apart = {key for key in {*had, *wanted} if had.get(key) != wanted.get(key)}
        if apart - PAIR_OWN or json.loads(receipt.read_text())["status"] != "recorded":
            raise Stop("usage", f"{name} was not recorded with these settings")
    elif not request.exists():
        write(request, wanted)
    elif (had := json.loads(request.read_text())) != wanted:
        short = had.get("schedule", [])
        if not (resume and short and {**had, "schedule": wanted.get("schedule")} == wanted
                and wanted["schedule"][:len(short)] == short):
            raise Stop("usage", f"{name} was started with other settings")
        # The next look of the seal pairs: the recorded pairs are kept by the driver.
        set_aside(request)
        if receipt.exists():
            set_aside(receipt)
        write(request, wanted)
    request_sha = sha(request)
    summary = {"status": "unfinished", "request_sha256": request_sha}
    report[name] = summary
    done = False
    if receipt.exists():
        done = name != "cleanup" and json.loads(receipt.read_text())["status"] == "recorded"
        if not done:
            if name == "calibration":
                raise Stop("usage", "calibration did not finish: start a new run")
            set_aside(receipt)
    elif resume and name == "calibration" and any(path != request for path in directory.iterdir()):
        raise Stop("usage", "calibration did not finish: start a new run")
    code = 0 if done or recorded else run(driver, request, receipt, timeout, directory)
    summary["exit_code"] = code
    if code != 0:
        raise Stop("unfinished", f"{name} driver failed")
    if receipt.is_symlink() or sha(request) != request_sha:
        raise ValueError("request or receipt path changed")
    actual = json.loads(receipt.read_text())
    summary["receipt_sha256"] = sha(receipt)
    if actual["format"] != FORMAT or actual["request_sha256"] != request_sha:
        raise ValueError("receipt does not identify its request")
    if actual["status"] in ("pending", "inconclusive", "unfinished", "mismatch"):
        summary["status"] = actual["status"]
        if actual.get("broken"):
            raise Stop("unfinished", f"{BROKEN}: {name}, {actual['reason']}")
        raise Stop("inconclusive" if actual["status"] == "pending" else actual["status"], f"{name} evidence is {actual['status']}")
    if actual["status"] != "recorded" or actual.get("cleanup") != "complete":
        raise Stop("unfinished", f"{name} cleanup is unconfirmed")
    if name != "cleanup":
        artifacts(directory, actual["artifacts"])
    if "schedule" in spec:
        expected = [(pair, mode) for pair, order in enumerate(spec["schedule"], 1) for mode in order]
        if [(leg["pair"], leg["mode"]) for leg in actual["legs"]] != expected:
            raise ValueError("paired schedule incomplete or out of order")
        allowed = ("verified", "censored", "wrong", *(("lost", "unchecked") if name in LOSERS else ()))
        if any(leg["outcome"] not in allowed for leg in actual["legs"]):
            raise ValueError("unobserved leg in a recorded phase")
        ids = [leg["attempt"] for leg in actual["legs"]]
        if len(ids) != len(set(ids)) or any(not isinstance(value, str) or not value for value in ids):
            raise ValueError("missing or duplicate trial identity")
        for leg in actual["legs"]:
            if leg["outcome"] == "censored":
                number(leg["deadline_ns"], 1)
            if name in ("P1", "P1-seal") and leg["outcome"] == "verified" and not {**common, **spec}.get("rehearsal"):
                if type(leg["committed"]) is not int or leg["committed"] < 100_000:
                    raise Stop("inconclusive", "P1 p99 needs at least 100000 commits per leg")
    summary["status"] = "recorded"
    for attempt in actual.get("discarded", []):
        record = f"{attempt}/leg.json"
        if record in actual["artifacts"] and json.loads((directory / record).read_text())["outcome"] == "wrong":
            raise Stop("mismatch", f"{name} had a wrong verdict before interruption")
    if actual.get("rerun"):
        if any(leg["outcome"] == "wrong" for retry in actual["rerun"] for leg in retry["legs"]):
            raise Stop("mismatch", f"{name} had a wrong verdict before retry")
        summary["rerun_pairs"] = [{"pair": record["pair"], "modes_that_skipped": record["modes_that_skipped"]}
                                  for record in actual["rerun"]]
    return actual


def verdicts(path, head, host_key):
    source = json.loads(path.read_text())
    if source["sha"] != head or source["host_facts_sha256"] != host_key:
        raise ValueError("oracle evidence does not belong to this host and revision")
    artifacts(path.parent, source["artifacts"])
    frozen = json.loads((ROOT / "tests/cases/S006/expected.json").read_text())
    expected = {case: json.loads((ROOT / "fixtures/kcases" / f"{case.lower()}.json").read_text())
                      ["runs"][0]["verdict"] for case in frozen["required_k_cases"]}
    statuses = source["checks"]
    failed = [case for case in CHECKS if statuses.get(case) == "mismatch"]
    pending = [case for case in CHECKS if statuses.get(case) not in ("match", "mismatch")
               and not (case in ("R4", "R6") and statuses.get(case) == "recorded")
               and not (case in MAY_NOT_RUN and statuses.get(case) == "not run")]
    findings = {}
    for mode in MODES[1:]:
        seen = source["methods"][mode]["k_verdicts"]
        if set(seen) != set(expected) or any(value not in ("PASS", "FAIL", "UNKNOWN") for value in seen.values()):
            raise Stop("inconclusive", "due oracle verdicts are incomplete")
        findings[mode] = seen == expected
        if mode in ("log", "key"):
            checks = {"N21": "FAIL", "N23": "FAIL"}
            if mode == "key":
                checks.update(N17="UNKNOWN", N22="FAIL")
            observed = source["methods"][mode]["negative_verdicts"]
            if any(observed.get(case) not in ("PASS", "FAIL", "UNKNOWN") for case in checks):
                findings[mode] = None
                pending.append(f"{mode} correctness")
                continue
            findings[mode] &= all(observed[case] == answer for case, answer in checks.items())
    return findings, pending, failed


def left_out(path):
    statuses = json.loads(path.read_text()).get("checks", {})
    return [case for case in MAY_NOT_RUN if statuses.get(case) == "not run"]


def bind_choice(decision, choice, pending, failed):
    """prior_gates and undo were judged for one ledger. They say nothing about another."""
    if decision and choice != ("key" if decision == "switch_to_key_ledger" else "log"):
        other = {"prior_gates", "undo"}
        pending = [*pending, *sorted(other - set(pending))]
        failed = [check for check in failed if check not in other]
    return pending, failed


def upper(value, maximum):
    low, high = bounds(value, 0)
    return "match" if high <= maximum else "mismatch" if low > maximum else "inconclusive"


def effect(record, valid, final_seal):
    if not valid:
        return "missed"
    lower, _ = bounds(record["ledger_increase"])
    seal = upper(record["seal_ratio"], 0.50)
    if seal == "match" or (lower >= 0.05 and bounds(record["median_contrast_ns"])[1] <= 0
                           and bounds(record["cpu_contrast_ns_per_row"])[1] <= 0):
        return "met"
    return "pending" if seal == "inconclusive" and not final_seal else "missed"


def selection(log, key, effects):
    if not log and not key:
        return "stop"
    if key and (not log or effects["key"] == "missed"):
        return "switch_to_key_ledger"
    if "pending" in effects.values():
        return None
    if all(state == "met" for state in effects.values()):
        return "continue_with_claim"
    return "continue_without_claim"


def _not_judged(state, *names):
    return {name: {"state": state, "decided": "2026-12-30", "by": "founder"} for name in names}


# What the first S006 does not judge. Recorded in every result; never a pass and never measured.
NOT_JUDGED = {**_not_judged("not applicable: no previous build", "mean_previous", "cpu_previous", "p99_previous",
                            "seal_previous"),
              **_not_judged("moved to S018 with BM-01.b", "batch_r2", "batch_previous", "batch_release")}


# Why a row keeps a method from being chosen (VALIDATION.md, BM-02.a and BM-02.e).
WHY = {"mismatch": "over the limit", "inconclusive": "not shown to be within the limit"}


def decide(analysis, correct, unusable, ineligible, seal_pairs, host="H1", ruled_out=(), key_not_better=None):
    metrics = analysis["methods"]
    eligible, reasons = {}, {}
    for method in ("log", "key"):
        m = metrics[method]
        if method in ruled_out:
            eligible[method], reasons[method] = False, {"P1": "could not hold the offered rate"}
            continue
        if not m:
            eligible[method], reasons[method] = False, {"P1": "a leg of it was not verified"}
            continue
        means = {name: upper(m[name], 1.05) for name in ("mean_off", "cpu_off")}
        # The p99 step rule fails only with an interval wholly above the limit.
        p99 = bounds(m["p99_off"], 0)[0] <= 1.05
        eligible[method] = (None if correct[method] is None else
                            correct[method] and method not in ineligible and p99
                            and all(state == "match" for state in means.values()))
        reasons[method] = {name: WHY[state] for name, state in means.items() if state != "match"}
        if not p99:
            reasons[method]["p99_off"] = WHY["mismatch"]
    effects = {rival: effect(analysis["effects"][rival], not ({"log", rival} & unusable), seal_pairs == 400)
               for rival in RIVALS}
    decision = None if None in eligible.values() else selection(eligible["log"], eligible["key"], effects)
    # Founder's rule: an unconfirmed cheaper ledger blocks only the switch to it and takes nothing from the log.
    if key_not_better and decision == "switch_to_key_ledger":
        decision = "continue_without_claim" if eligible["log"] else "stop"
        reasons["key"]["P1-long"] = key_not_better
    result = {"eligible": eligible, "reasons": reasons, "effects": effects, "provisional_decision": decision, "status": "inconclusive",
              "not_judged": NOT_JUDGED}
    if decision == "stop":
        result["status"] = "mismatch"
    elif decision:
        chosen = "key" if decision == "switch_to_key_ledger" else "log"
        gates = {}
        interval = metrics[chosen].get("seal_p95_ns")
        gates["seal_p95_ns"] = ("inconclusive" if interval is None or chosen in unusable
                                else upper(interval, 2_000_000_000))
        # A fixed limit missed on the small host decides nothing; ratios on one host stay final.
        if host in SMALL_HOSTS and gates["seal_p95_ns"] == "mismatch":
            gates["seal_p95_ns"] = "inconclusive"
        # BM-02.a: commit p99 of the chosen method against capture off, judged here from pair a's P1.
        interval = metrics[chosen].get("p99_off")
        gates["commit_p99"] = ("inconclusive" if interval is None or chosen in unusable | set(ineligible)
                               else upper(interval, COMMIT_P99_LIMIT))
        result.update(selected_gates=gates, status="mismatch" if "mismatch" in gates.values() else
                      "inconclusive" if "inconclusive" in gates.values() else "match")
    return result


def measure(driver, directory, common, correct, seal_pairs, timeout, report, run=run_driver, sources=None):
    attempted = False
    result = {"status": "unfinished", "provisional_decision": None}
    try:
        joined = sources is not None
        attempted = not joined
        pilot = stage(driver, directory, common, "calibration", {"mode": "off"}, timeout, report, run, recorded=joined)
        rate = number(pilot["maximum_commits_per_second"], 1) * 0.70
        unusable, ineligible, losing_incomplete, lost, ruled_out = set(), set(), set(), {}, set()
        eight_wrong, ledger_check, unchecked, p1 = set(), None, {}, None
        seen = set()
        for name, spec in workload_stages(rate, seal_pairs):
            if joined and name.startswith("P1D-"):  # each may have stopped at its own look
                recorded = json.loads((directory / name / "request.json").read_text())["schedule"]
                spec["schedule"] = schedule(len(recorded), MODES[1:])
            phase = stage(driver, directory, common, name,
                          {"reuse_sessions": True, "fresh_clones": True, **spec}, timeout, report, run,
                          recorded=joined)
            if name == "P1":
                p1 = spec, phase["legs"]
            if name == "P1-seal" and (rows := dearer_log(p1[1], phase["legs"])):
                try:
                    long = stage(driver, directory, common, "P1-long",
                                 {"reuse_sessions": True, "fresh_clones": True, **long_spec(p1[0])}, timeout, report,
                                 run, recorded=joined)
                    # A wrong verdict rules its method out, here as anywhere.
                    ineligible.update(leg["mode"] for leg in long["legs"] if leg["outcome"] == "wrong")
                    if any(leg["outcome"] != "verified" for leg in long["legs"]):
                        raise ValueError("a long leg is not verified")
                    # Judged on the rows that set the check off.
                    state = "held" if set(rows) <= set(dearer_log(long["legs"])) else "turned round"
                except (Stop, OSError, ValueError, KeyError, TypeError):
                    state = "missing or broken"
                ledger_check = {"rows": rows, "state": state,
                                "note": "The 300 s legs are not sealed: their CPU per committed row is the CPU of "
                                        "the commits without the seal. The 120 s figure it checks includes the seal."}
            if name in LOSERS:  # it lost that case only; the run goes on
                for mode in phase.get("ruled_out", []):
                    if mode == "off":  # no baseline for this case
                        losing_incomplete.add(name)
                    else:
                        lost.setdefault(name, {})[mode] = "lost, could not hold the rate"
            else:
                ruled_out.update(phase.get("ruled_out", []))
            for leg in phase["legs"]:
                if leg["attempt"] in seen:
                    raise ValueError("trial reused across phases")
                seen.add(leg["attempt"])
                if name in LOSERS:
                    # Founder's decision: a method over the time limit, or one that skips on its own account,
                    # has lost that case. It is reported, and the run goes on.
                    over = leg["outcome"] == "censored" and leg["deadline_ns"] >= LOSER_LIMIT_NS
                    if leg["outcome"] == "lost":
                        lost.setdefault(name, {})[leg["mode"]] = "lost, " + leg["reason"]
                    elif leg["outcome"] == "unchecked":
                        unchecked.setdefault(name, {})[leg["mode"]] = {"state": leg["reason"],
                                                                      "seal_ns": leg.get("seal_ns")}
                    elif over or (leg["outcome"] == "censored" and leg["mode"] != "off"):
                        lost.setdefault(name, {})[leg["mode"]] = "lost, over 900 s" if over else "lost, could not hold the rate"
                    elif leg["outcome"] != "verified":
                        losing_incomplete.add(name)
                    continue
                mode = leg["mode"]
                if name == "P1D-8":  # only reported, but not optional
                    if leg["outcome"] == "wrong":
                        eight_wrong.add(mode)
                    # A censored leg is a figure of that mode, reported with its count.
                    elif leg["outcome"] == "verified" and mode != "off" and leg.get("seal_ns") is None:
                        raise Stop("unfinished", "P1D-8 is incomplete")
                    continue
                if leg["outcome"] != "verified":
                    unusable.add(mode)
                    if leg["outcome"] == "wrong" or name in ("P1", "P1-seal"):
                        ineligible.add(mode)
                elif "seal_end" in spec and mode != "off":
                    if (seal_ns := leg.get("seal_ns")) is None:
                        unusable.add(mode)
                    else:
                        number(seal_ns, 0)
        if "off" in unusable | ruled_out:
            raise Stop("inconclusive", "the matched capture-off comparison is incomplete")
        if losing_incomplete:
            raise Stop("inconclusive", "losing-case evidence is incomplete: " + ", ".join(sorted(losing_incomplete)))
        analysis = stage(driver, directory, common, "analysis",
                         {"inputs": {name: item["receipt_sha256"] for name, item in report.items()
                                     if name != "P1-long"},
                          "load_pairs": LOAD_PAIRS, "seal_pairs": seal_pairs,
                          "trial_concurrency": [1, 8], "bootstrap_resamples": 10_000,
                          "effect_units": "paired original units", "separate_concurrency_bounds": True,
                          "no_speed_evidence": sorted(unusable), **({"sources": sources} if joined else {})},
                         timeout, report, run)
        result = decide(analysis["bounds"], correct, unusable, ineligible, seal_pairs, common.get("host", "H1"),
                        ruled_out, None if not ledger_check or ledger_check["state"] == "held"
                        else "the check at 300 s is " + ledger_check["state"])
        result["cheaper_ledger_check"] = ledger_check
        result["censored_and_lost"] = lost
        result["sealed_not_checked"] = unchecked
        result["eight_branches"] = {"state": "reported, not judged", "seal_ns": analysis["bounds"].get("eight_branches")}
        if eight_wrong:
            result.update(status="mismatch", provisional_decision=None,
                          reason="a wrong verdict at eight branches: " + ", ".join(sorted(eight_wrong)))
    except Stop as error:
        result.update(status=error.status, reason=str(error))
    except (OSError, ValueError, KeyError, TypeError, RuntimeError, subprocess.SubprocessError,
            SystemExit, KeyboardInterrupt) as error:
        result.update(reason=f"measurement incomplete ({type(error).__name__})")
    finally:
        if attempted:
            try:
                stage(driver, directory, common, "cleanup", {}, 120, report, run)
            except (OSError, ValueError, KeyError, TypeError, RuntimeError, Stop,
                    subprocess.SubprocessError, SystemExit, KeyboardInterrupt):
                result.update(status="unfinished", reason="measured-host cleanup not confirmed",
                              provisional_decision=None)
    try:
        for name, summary in report.items():
            if summary["status"] != "recorded":
                continue
            path = directory / name / "receipt.json"
            if path.is_symlink() or sha(path) != summary["receipt_sha256"]:
                raise ValueError("stage receipt changed")
            if name != "cleanup":
                artifacts(path.parent, json.loads(path.read_text())["artifacts"])
    except (OSError, ValueError, KeyError, TypeError):
        result.update(status="unfinished", reason="measured receipts changed", provisional_decision=None)
    return result


LOSER_LIMIT_NS = 900 * 10**9
COMMIT_P99_LIMIT = 1.05



def start_state(samples):
    """BM-04.a on the absolute limit alone, from the 200 samples."""
    found = ranks(samples)
    state = ("match" if found["upper_ns"] <= START_LIMIT_NS else
             "mismatch" if found["lower_ns"] > START_LIMIT_NS else "inconclusive")
    return state, found


def branch_starts(options, folder, common):
    """BM-04.a once, on pair c: 200 branch starts (founder's decision: absolute limit alone at the first S006).
    The timer is S003's. It never ends the pair: whatever goes wrong is recorded as not measured, and --join
    then cannot say match."""
    target = folder / "BM-04.a"
    if (target / "result.json").is_file():
        return
    if target.exists():  # stopped half way: kept, and measured again from the first start
        set_aside(target)
    target.mkdir(mode=0o700)
    try:
        remote = Remote(SimpleNamespace(measured=options.measured, remote_root=options.remote_root,
                                        database="tyn_orders", pg_bin=options.pg_bin, seed=options.seed))
        remote.attempts_path = target / "attempts.json"
        remote_dir = Path(f"/tmp/tyn-s003-{uuid.uuid4().hex}")
        remote.helper("_prepare", remote_dir, options.pg_bin, options.host, options.seed, common["sha"], timeout=660)
        samples = [run_once(remote, remote_dir, remote_dir / "noop.sql", "bm04a")[0]["client_ready_ns"]
                   for _ in range(STARTS)]
        write(target / "samples.json", {"client_ready_ns": samples})
        state, found = start_state(samples)
        write(target / "result.json", {"benchmark": "BM-04.a", "status": state, "sha": common["sha"],
                                       "absolute_limit_ms": START_LIMIT_NS // 1_000_000,
                                       "relative": "not applicable", **found})
    except (OSError, ValueError, KeyError, TypeError, RuntimeError, Stop, subprocess.SubprocessError) as error:
        write(target / "not-measured.json", {"state": "not measured", "reason": f"{type(error).__name__}: {error}"})


def start_gate(folder, head):
    """BM-04.a as --join judges it, from the samples of pair c."""
    try:
        target = folder / "BM-04.a"
        state, stats = start_state(json.loads((target / "samples.json").read_text())["client_ready_ns"])
        recorded = json.loads((target / "result.json").read_text())
        if recorded != {"benchmark": "BM-04.a", "status": state, "sha": head,
                        "absolute_limit_ms": START_LIMIT_NS // 1_000_000, "relative": "not applicable", **stats}:
            return "inconclusive"
        return state
    except (OSError, ValueError, KeyError, TypeError):
        return "inconclusive"


def host_versions(facts):
    """Kernel, ZFS and PostgreSQL of a host, from the lines host_setup recorded in its facts file."""
    lines = facts.read_text().splitlines()
    found = {}
    for name, command, field in (("kernel", "$ uname -srm", 1), ("zfs", "$ cat /sys/module/zfs/version", 0),
                                 ("postgresql", f"$ {PG_VERSION_COMMAND}", 2)):
        after = [lines[index + 1].split() for index, line in enumerate(lines[:-1]) if line == command]
        if len(after) != 1 or len(after[0]) <= field or after[0][0] == "$":
            raise Stop("usage", f"{facts.name} has no {name} version line")
        found[name] = after[0][field].split("-")[0] if name == "zfs" else after[0][field]
    return found


def correctness_host(facts, pair_facts):
    """The host that ran correctness: the same kernel, ZFS and PostgreSQL as every pair. It may be marked as a
    rehearsal host, which times nothing; then the report says so."""
    versions = host_versions(facts)
    for path in pair_facts:
        if differ := sorted(name for name, value in host_versions(path).items() if versions[name] != value):
            raise Stop("usage", "the correctness host differs in " + ", ".join(differ))
    rehearsal = REHEARSAL_MARK in facts.read_text()
    return {"host_facts_sha256": sha(facts), "versions": versions,
            "use": "correctness only, no timing" if rehearsal else "correctness and timing"}


def pair_recorded(pair):
    return f"pair {pair} recorded: judged only by --join"


def pair_run(driver, directory, common, options, timeout, report, run=run_driver):
    """The stages of one host pair. It records and never judges: --join does."""
    result = {"status": "unfinished", "provisional_decision": None}
    resume = bool(options.resume)

    def step(name, spec, limit=timeout):
        return stage(driver, directory, common, name, spec, limit, report, run, resume)

    try:
        if resume:  # reclaim whatever a killed session left on the measured host
            step("cleanup", {}, 120)
        rate = number(step("calibration", {"mode": "off"})["maximum_commits_per_second"], 1) * 0.70
        specs = dict(workload_stages(rate, options.seal_pairs))
        specs["P1"].update(schedule=specs["P1"]["schedule"][:options.p1_pairs],
                           duration_seconds=options.p1_seconds, warmup_seconds=options.p1_warmup)
        if options.pair == "c":
            branch_starts(options, directory, common)
        p1 = []
        for name in PAIRS[options.pair]:
            if name == "P1-seal":
                specs[name]["schedule"] = specs[name]["schedule"][:options.p1_pairs]
            if options.sample_pairs and specs[name]["profile"] == "P1D":
                specs[name]["schedule"] = specs[name]["schedule"][:options.sample_pairs]
            phase = step(name, {"reuse_sessions": True, "fresh_clones": True, **specs[name]})
            if look := phase.get("seal_look"):
                result["seal_look"] = look  # before the servers go: --resume with --seal-pairs of "next"
            if name == "P1":
                p1 = phase["legs"]
            # A rehearsal runs the long legs whatever the figures say: a trial has to reach every stage.
            if name == "P1-seal" and (common.get("rehearsal") or dearer_log(p1, phase["legs"])):
                extra = long_spec(specs["P1"])
                extra["schedule"] = extra["schedule"][:options.p1_pairs]
                if options.p1_seconds < P1_SECONDS or options.p1_warmup < P1_WARMUP:  # rehearsal
                    extra.update(duration_seconds=options.p1_seconds, warmup_seconds=options.p1_warmup)
                try:
                    step("P1-long", {"reuse_sessions": True, "fresh_clones": True, **extra})
                # Missing or broken blocks the switch at --join; it must not cost the pair its P1.
                except (Stop, OSError, ValueError, KeyError, TypeError, RuntimeError, subprocess.SubprocessError):
                    pass
        result.update(status="inconclusive", reason=pair_recorded(options.pair))
    except Stop as error:
        result.update(status=error.status, reason=str(error))
    except (OSError, ValueError, KeyError, TypeError, RuntimeError, subprocess.SubprocessError,
            SystemExit, KeyboardInterrupt) as error:
        result.update(reason=f"measurement incomplete ({type(error).__name__})")
    finally:
        try:
            step("cleanup", {}, 120)
        except (OSError, ValueError, KeyError, TypeError, RuntimeError, Stop,
                subprocess.SubprocessError, SystemExit, KeyboardInterrupt):
            result.update(status="unfinished", reason="measured-host cleanup not confirmed")
    return result


def gather(folders, directory):
    """Copy the stages of the three pair folders into one. Anything that differs between them is refused."""
    commons = [json.loads((folder / "common.json").read_text()) for folder in folders]
    by_pair = {common.get("host_pair"): (folder, common) for folder, common in zip(folders, commons)}
    if set(by_pair) != set(PAIRS):
        raise Stop("usage", "--join takes the folders of pair a, pair b and pair c")
    differ = [key for key in SAME_FOR_ALL if len({json.dumps(common.get(key), sort_keys=True) for common in commons}) > 1]
    if differ:
        raise Stop("usage", "the pairs differ in " + ", ".join(differ))
    sources = {}
    for pair, names in PAIRS.items():
        folder, common = by_pair[pair]
        if REHEARSAL_MARK in (folder / "host-facts.txt").read_text():
            raise Stop("usage", f"pair {pair} ran on a rehearsal host: its timings are never judged")
        # The pair's own final checks (hosts, latency hold, driver) must have held.
        ended = json.loads((folder / "run.json").read_text())
        if ended.get("status") != "inconclusive" or ended.get("reason") != pair_recorded(pair):
            raise Stop("usage", f"the run of pair {pair} did not end as recorded: {ended.get('reason')}")
        if (manifest(folder) != (folder / "SHA256SUMS").read_text()
                or sha(folder / "host-facts.txt") != common["host_facts_sha256"]):
            raise Stop("usage", f"pair {pair} evidence changed")
        pilot = json.loads((folder / "calibration/receipt.json").read_text())
        rate = number(pilot["maximum_commits_per_second"], 1) * 0.70
        extra = ("calibration", *(("P1-long",) if pair == "a" and (folder / "P1-long").is_dir() else ()))
        for name in (*names, *extra):
            request = json.loads((folder / name / "request.json").read_text())
            if any(request.get(key) != common[key] for key in ("host_pair", "run_id", "host_facts_sha256")):
                raise Stop("usage", f"{name} belongs to a different pair run")
            if request.get("offered_rate", rate) != rate:
                raise Stop("usage", f"{name} was not offered its own pair's rate")
        if pair != "a":
            extra = ()
        for name in (*names, *extra):
            shutil.copytree(folder / name, directory / name, symlinks=True)
            sources[name] = common["run_id"]
    if (by_pair["c"][0] / "BM-04.a").is_dir():
        shutil.copytree(by_pair["c"][0] / "BM-04.a", directory / "BM-04.a", symlinks=True)
    return by_pair, sources


def latency_held():
    """True when this host holds the zero CPU wake-up latency request that timing runs need."""
    done = subprocess.run(CPU_LATENCY_CHECK, capture_output=True, text=True, timeout=10)
    return done.returncode == 0 and cpu_latency_is_zero(done.stdout)


def measured_host(remote, pg_bin, host="H1"):
    # Remote.helper runs accept_s003.py, which has no _host mode.
    return json.loads(checked(*remote.command("target/pins/python/bin/python3", "-B", "ci/accept_s006.py",
                                              "_host", pg_bin, host), timeout=30))


def judged_checks(oracles, head, facts_sha):
    """The K verdicts of the first oracle file and, per file, the ledger it judged and what it left open."""
    checks, correct = [], {}
    for path in oracles:
        found, pending, failed = verdicts(path, head, facts_sha)
        # A method is correct only if every file says so.
        for mode, value in found.items():
            had = correct.get(mode, True)
            correct[mode] = False if False in (had, value) else None if None in (had, value) else True
        checks.append((json.loads(path.read_text()).get("choice"), pending, failed, left_out(path)))
    return correct, checks


def apply_checks(result, checks, correct, starts):
    decision = result.get("provisional_decision")
    wanted = "key" if decision == "switch_to_key_ledger" else "log"
    pending, failed, not_run = set(), set(), set()
    choices = set()
    for choice, missing, errors, omitted in checks:
        if choice not in ("log", "key") or choice in choices:
            raise Stop("usage", "expected one oracle per ledger choice")
        choices.add(choice)
        ignored = set() if choice == wanted else {"prior_gates", "undo"}
        pending.update(set(missing) - ignored)
        failed.update(set(errors) - ignored)
        not_run.update(omitted)
    for choice in {"log", "key"} - choices:
        pending.add(f"{choice} oracle")
    result.update(pending_checks=sorted(pending), failed_checks=sorted(failed), not_run_checks=sorted(not_run))
    result.setdefault("selected_gates", {})["branch_start_p95"] = starts
    if starts != "match" and result["status"] == "match":
        result.update(status="inconclusive", reason="BM-04.a is not within 1,500 ms or was not measured")
    # A wrong K verdict rules out its method and no other: decide() has done so. It is named in the report.
    result["wrong_k_verdicts"] = sorted(mode for mode, value in correct.items() if value is False)
    if failed and result["status"] in ("match", "inconclusive"):
        result.update(status="mismatch", reason="an independent S006 check failed")
    if pending and result["status"] == "match":
        result.update(status="inconclusive", reason="independent S006 checks remain pending")


def joined(options):
    """Judge the three pair folders as one S006 run, on the revision that made them."""
    run_id = uuid.uuid4().hex
    folder = ROOT / "bench/results/S006" / run_id
    report, common = {}, {"step": "S006", "run_id": run_id}
    result = {"status": "unfinished", "provisional_decision": None}
    try:
        folder.mkdir(parents=True, mode=0o700)
        if options.driver is None or not options.oracle_evidence:
            raise Stop("inconclusive", "S006 needs the workload driver and independent oracle evidence")
        by_pair, sources = gather([path.resolve(strict=True) for path in options.join], folder)
        first = by_pair["a"][1]
        # Correctness runs on a fourth pair: --host-facts is that pair's file, which the oracle files carry.
        correctness = sha(options.host_facts.resolve(strict=True))
        if first["sha"] != clean_head() or first["host"] != options.host:
            raise Stop("usage", "join on the revision and host type that made the folders")
        driver = options.driver.resolve(strict=True)
        if sha(driver) != first["driver_sha256"]:
            raise Stop("usage", "the workload driver differs from the one that ran")
        oracles = [path.resolve(strict=True) for path in options.oracle_evidence]
        common.update({key: first[key] for key in SAME_FOR_ALL if key in first},
                      host_facts_sha256=correctness, sources=sources,
                      pair_host_facts={pair: own["host_facts_sha256"] for pair, (_, own) in by_pair.items()},
                      oracle_sha256=[sha(path) for path in oracles])
        common["correctness_host"] = correctness_host(
            options.host_facts, [by_pair[pair][0] / "host-facts.txt" for pair in PAIRS])
        correct, checks = judged_checks(oracles, first["sha"], correctness)
        seal_pairs = len(json.loads((folder / "P1D-1/request.json").read_text())["schedule"])
        stage_common = {key: value for key, value in common.items()
                        if key not in ("sources", "pair_host_facts", "oracle_sha256", "correctness_host")}
        result = measure(driver, folder, stage_common, correct, seal_pairs, 18 * 3600, report, run=run_driver,
                         sources=sources)
        apply_checks(result, checks, correct, start_gate(folder, first["sha"]))
        if (clean_head() != first["sha"] or sha(driver) != first["driver_sha256"]
                or sha(options.host_facts) != correctness or [sha(path) for path in oracles] != common["oracle_sha256"]):
            raise Stop("mismatch", "the revision, driver, host facts or oracle evidence changed during join")
        if first.get("rehearsal"):
            result.update(status="inconclusive", reason="a rehearsal is never judged", provisional_decision=None)
    except Stop as error:
        result = {"status": error.status, "reason": str(error), "provisional_decision": None}
    except (OSError, ValueError, KeyError, TypeError, RuntimeError, shutil.Error) as error:
        result = {"status": "unfinished", "reason": f"S006 incomplete ({type(error).__name__})",
                  "provisional_decision": None}
    summary = folder / "run.json"
    write(summary, {**common, **result, "stages": report})
    seal(folder)
    print(json.dumps({"status": result["status"], "host": options.host, "results": str(folder)}))
    return EXIT[result["status"]]


def main(args):
    if args[:1] == ["_host"]:
        boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        print(json.dumps({"boot": boot, "sha": clean_head(), "versions": measured_versions(args[1], args[2]),
                          "latency_held": latency_held()}))
        return 0
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--host", choices=[*SMALL_HOSTS, "H1"], required=True)
    parser.add_argument("--host-facts", type=Path, required=True)
    parser.add_argument("--measured", help="SSH alias of the measured host")
    parser.add_argument("--remote-root", help="absolute clean checkout on the measured host")
    parser.add_argument("--pg-bin", default="/usr/lib/postgresql/18/bin")
    parser.add_argument("--seed", default="s006-log", help="the measured seed of pair c's branch starts (BM-04.a)")
    parser.add_argument("--driver", type=Path, help="operator-supplied S006 workload and statistics executable")
    parser.add_argument("--oracle-evidence", type=Path, action="append",
                        help="independent case receipts from this host and revision; once per ledger")
    parser.add_argument("--seal-pairs", type=int, choices=(100, 200, 400), default=100,
                        help="the look; with --resume a larger one extends the recorded pairs")
    parser.add_argument("--pair", choices=PAIRS, help="run the stages of one host pair")
    parser.add_argument("--join", type=Path, nargs=3, help="judge the folders of the three pairs as one run")
    parser.add_argument("--p1-pairs", type=int, default=LOAD_PAIRS, help="fewer only in a rehearsal of --pair")
    parser.add_argument("--sample-pairs", type=int, help="P1D pairs of a rehearsal of --pair")
    parser.add_argument("--p1-seconds", type=int, default=P1_SECONDS, help="shorter only in a rehearsal of --pair")
    parser.add_argument("--p1-warmup", type=int, default=P1_WARMUP, help="shorter only in a rehearsal of --pair")
    parser.add_argument("--resume", help="run id of a stopped --pair run: its finished pairs are kept")
    options = parser.parse_args(args)
    changed = [name for name in ("p1_pairs", "sample_pairs", "p1_seconds", "p1_warmup", "resume")
               if getattr(options, name) != parser.get_default(name)]
    if changed and not options.pair:
        parser.error("these options belong to --pair: " + ", ".join(changed))
    if not (1 <= options.p1_pairs <= LOAD_PAIRS and (options.sample_pairs is None or 1 <= options.sample_pairs <= 100)
            and 0 < options.p1_seconds <= P1_SECONDS and 0 <= options.p1_warmup <= P1_WARMUP):
        parser.error("a rehearsal takes 1 to 30 P1 pairs, 1 to 100 sample pairs, 1 to 120 s and 0 to 30 s warmup")
    if options.resume and not re.fullmatch(r"[0-9a-f]{32}", options.resume):
        parser.error("--resume takes a run id")
    if options.join:
        return joined(options)
    try:
        facts = options.host_facts.read_text()
        if not facts.strip() or REHEARSAL_MARK in facts or (REDUCED_MARK in facts) != (options.host in SMALL_HOSTS):
            raise ValueError("host facts must describe the claimed host")
        head = clean_head()
    except (OSError, ValueError, RuntimeError):
        print("S006: invalid host facts or checkout", file=sys.stderr)
        return EXIT["usage"]
    run_id = options.resume or uuid.uuid4().hex
    folder = ROOT / "bench/results/S006" / run_id
    facts_file = folder / "host-facts.txt"
    if options.resume:
        if not (folder / "common.json").is_file() or facts_file.read_text() != facts:
            print("S006: nothing to resume here with these host facts", file=sys.stderr)
            return EXIT["usage"]
        if (folder / "run.json").exists():
            set_aside(folder / "run.json")
    else:
        folder.mkdir(parents=True, mode=0o700)
        facts_file.write_text(facts)
    common = {"step": "S006", "run_id": run_id, "sha": head, "host": options.host,
              "host_facts_sha256": sha(facts_file), "fixture_seed": PROFILE_SEED}
    if options.pair:
        common["host_pair"] = options.pair  # not "pair": in a trial that is the number of the leg pair
        if (options.sample_pairs or options.p1_pairs < LOAD_PAIRS or options.p1_seconds < P1_SECONDS
                or options.p1_warmup < P1_WARMUP):
            common["rehearsal"] = True
    report = {}
    result = {"status": "unfinished", "provisional_decision": None}
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(EXIT["unfinished"]))
    try:
        if options.driver is None or (options.oracle_evidence is None and not options.pair):
            raise Stop("inconclusive", "S006 needs the measured workload driver and independent oracle evidence")
        if not options.measured or not options.remote_root or not Path(options.remote_root).is_absolute():
            raise Stop("usage", "provide the separate measured host alias and its absolute checkout")
        pins = tomllib.loads((ROOT / "versions.toml").read_text())
        if platform.system() != "Linux" or platform.python_version() != pins["python"]["version"]:
            raise Stop("usage", "use pinned Python on a separate Linux load host")
        remote = Remote(options)
        measured = measured_host(remote, options.pg_bin, options.host)
        if (measured["sha"] != head or uuid.UUID(measured["boot"]) ==
                uuid.UUID(Path("/proc/sys/kernel/random/boot_id").read_text().strip())):
            raise Stop("usage", "load and measured hosts must run the same revision on separate boots")
        if not (latency_held() and measured.get("latency_held")):
            raise Stop("usage", "both hosts must hold the zero CPU latency request")
        driver = options.driver.resolve(strict=True)
        if not driver.is_file() or not os.access(driver, os.X_OK):
            raise Stop("usage", "the workload driver must be executable")
        common.update(measured_versions=measured["versions"], driver_sha256=sha(driver))
        target = {"measured_alias": options.measured, "remote_root": str(options.remote_root), "pg_bin": options.pg_bin}
        oracles = []
        if options.pair:
            saved = folder / "common.json"
            if not options.resume:
                write(saved, common)
            elif json.loads(saved.read_text()) != common:
                raise Stop("usage", "the revision, host, versions or driver differ from the stopped run")
            result = pair_run(driver, folder, {**common, "target": target}, options, 16 * 3600, report)
        else:
            oracles = [path.resolve(strict=True) for path in options.oracle_evidence]
            common["oracle_sha256"] = [sha(path) for path in oracles]
            correct, checks = judged_checks(oracles, head, common["host_facts_sha256"])
            branch_starts(options, folder, common)
            result = measure(driver, folder, {**common, "target": target}, correct, options.seal_pairs, 18 * 3600, report)
            apply_checks(result, checks, correct, start_gate(folder, head))
        if (clean_head() != head or sha(driver) != common["driver_sha256"]
                or (oracles and [sha(path) for path in oracles] != common["oracle_sha256"])
                or measured_host(remote, options.pg_bin, options.host) != measured or not latency_held()):
            raise Stop("mismatch", "a host, the revision, driver or oracle evidence changed")
    except Stop as error:
        result = {"status": error.status, "reason": str(error), "provisional_decision": None}
    except (OSError, ValueError, KeyError, TypeError, RuntimeError, subprocess.SubprocessError,
            SystemExit, KeyboardInterrupt) as error:
        result = {"status": "unfinished", "reason": f"S006 incomplete ({type(error).__name__})",
                  "provisional_decision": None}
    finally:
        summary = folder / "run.json"
        write(summary, {**common, **result, "stages": report})
        try:
            seal(folder)
        except (OSError, ValueError):
            result.update(status="unfinished", reason="could not seal the evidence", provisional_decision=None)
            write(summary, {**common, **result, "stages": report})
    print(json.dumps({"status": result["status"], "host": options.host, "results": str(folder),
                      **({"seal_look": result["seal_look"]} if "seal_look" in result else {})}))
    return BROKEN_EXIT if result.get("reason", "").startswith(BROKEN) else EXIT[result["status"]]


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
